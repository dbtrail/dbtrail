//go:build integration

package consoleapp

import (
	"context"
	"database/sql"
	"fmt"
	"io"
	"net"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/console"
	"github.com/dbtrail/dbtrail/internal/pgshim"
	"github.com/dbtrail/dbtrail/internal/reconstruct"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

const (
	pgNkwOrders = "pgnkw_orders"
	pgNkwNoKey  = "pgnkw_nokey"
	pgNkwMixed  = "Pgnkw Mixed Log" // capitals and spaces, quoted everywhere
	pgNkwGain   = "pgnkw_gain"
	pgNkwLose   = "pgnkw_lose"
	pgNkwLose2  = "pgnkw_lose2"
	pgNkwSlot   = "bintrail_pgnkw_slot"
	pgNkwPub    = "bintrail_pgnkw_pub"
	pgNkwRole   = "dbtrail_fwd_nkw"
	pgNkwPass   = "fwd-pw-nkw"
)

// pgNkwFooterRead is when the rows of table's file in snapshot dir were read
// from the source, by its footer (reconstruct.PGReadPoint).
func pgNkwFooterRead(t *testing.T, dir, table string) (time.Time, baseline.DumpMetadata) {
	t.Helper()
	found, err := filepath.Glob(filepath.Join(dir, "*", table+".parquet"))
	if err != nil || len(found) != 1 {
		t.Fatalf("snapshot %s: want one %s.parquet, found %v (err %v)", dir, table, found, err)
	}
	md, err := baseline.ReadParquetMetadata(found[0])
	if err != nil {
		t.Fatalf("read the footer of %s: %v", found[0], err)
	}
	_, at := reconstruct.PGReadPoint(md)
	if at.IsZero() {
		t.Fatalf("the footer of %s does not say when its rows were read", found[0])
	}
	return at, md
}

// A table with no primary key, which every update of the copy publishes as
// its last full read left it (#3424), read through the PostgreSQL port, end
// to end: a real PostgreSQL, real capture, a full read, changes, the
// schedule's own update, then statements in fast mode and in fresh mode.
// Before, in fast mode the port answered such a table from the copy, with
// rows the source no longer has, and said nothing. Now it is listed beside
// the tables capture did not keep whole: the source answers a statement that
// reads it (table_not_captured), and where the copy answers (SUMMARIZE, a
// command of its own) the client is told, once per table, that the copy holds
// it as of its last full read, and when that read was.
//
// The tables:
//   - pgnkw_orders: a key; read by the copy, no notice;
//   - pgnkw_nokey: no key, written to after the full read;
//   - "Pgnkw Mixed Log": no key, a name with capitals and spaces;
//   - pgnkw_gain: no key at the full read, written to, then given one and
//     read again: it leaves the list;
//   - pgnkw_lose: a key at the full read, changed under it by an update,
//     then the key dropped: it joins the list, with no full read's time;
//   - pgnkw_lose2: a key at the full read, then dropped: it joins the list,
//     with its full read's time.
func TestIntegrationPGRouterTableWithNoKeyIsTold_3420(t *testing.T) {
	testutil.SkipIfNoMySQL(t)
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Minute)
	defer cancel()
	t.Setenv("BINTRAIL_SQL_TAILS", "")
	t.Cleanup(func() { console.EnablePostgresTails(false) })

	baseDSN, source, exec1 := pgTestSource(t, ctx, pgNkwOrders, pgNkwSlot, pgNkwPub, "id int PRIMARY KEY, status text")
	mixed := `"` + pgNkwMixed + `"`
	others := []string{pgNkwNoKey, mixed, pgNkwGain, pgNkwLose, pgNkwLose2}
	dropOthers := func() {
		for _, tbl := range others {
			_, _ = source.Exec(context.Background(), "DROP TABLE IF EXISTS "+tbl).ReadAll()
		}
	}
	dropOthers()
	t.Cleanup(dropOthers)
	exec1("CREATE TABLE " + pgNkwNoKey + " (id int, status text)")
	exec1("CREATE TABLE " + mixed + " (id int, status text)")
	exec1("CREATE TABLE " + pgNkwGain + " (id int NOT NULL, status text)")
	exec1("CREATE TABLE " + pgNkwLose + " (id int PRIMARY KEY, status text)")
	exec1("CREATE TABLE " + pgNkwLose2 + " (id int PRIMARY KEY, status text)")
	for _, tbl := range others {
		exec1("ALTER TABLE " + tbl + " REPLICA IDENTITY FULL")
	}
	exec1("ALTER PUBLICATION " + pgNkwPub + " ADD TABLE " + strings.Join(others, ", "))
	exec1("INSERT INTO " + pgNkwOrders + " VALUES (1, 'paid'), (2, 'paid')")
	exec1("INSERT INTO " + pgNkwNoKey + " VALUES (1, 'paid'), (2, 'paid')")
	exec1("INSERT INTO " + mixed + " VALUES (1, 'paid')")
	exec1("INSERT INTO " + pgNkwGain + " VALUES (1, 'paid')")
	exec1("INSERT INTO " + pgNkwLose + " VALUES (1, 'paid')")
	exec1("INSERT INTO " + pgNkwLose2 + " VALUES (1, 'paid')")
	exec1(`DO $$ BEGIN IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '` + pgNkwRole + `') THEN EXECUTE 'DROP OWNED BY ` + pgNkwRole + `'; END IF; END $$`)
	exec1("DROP ROLE IF EXISTS " + pgNkwRole)
	exec1("CREATE ROLE " + pgNkwRole + " LOGIN PASSWORD '" + pgNkwPass + "'")
	exec1("GRANT SELECT ON " + pgNkwOrders + ", " + strings.Join(others, ", ") + " TO " + pgNkwRole)
	t.Cleanup(func() {
		bg := context.Background()
		for _, s := range []string{"DROP OWNED BY " + pgNkwRole, "DROP ROLE IF EXISTS " + pgNkwRole} {
			_, _ = source.Exec(bg, s).ReadAll()
		}
	})

	mon, bootDSN := pgTestMonitor(t, ctx, 200*time.Millisecond)
	_, _, sup := newScheduleFixture(t, true)
	f := newRouterFiles(t)
	b := newBackupScheduler(sup, f.owner, true, false)
	b.window = b.measureWindow
	b.carryDefault = true
	sup.tableDeltas = true
	t.Cleanup(sup.postRefresh.Wait)
	snapshots := t.TempDir()
	e, err := f.owner.Add(console.ServerEntry{
		Name: "pg-nkw", Flavor: console.FlavorPostgres,
		SourceDSN: baseDSN, SourceSlot: pgNkwSlot, SourcePublication: pgNkwPub,
		Schemas: "public", BaselineDir: snapshots,
		RouteDSN:       withAccount(t, baseDSN, pgNkwRole, pgNkwPass),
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
	pgTestStart(t, ctx, mon, bootDSN, source, e)
	fullRead := func(what string) {
		t.Helper()
		if err := sup.Trigger(console.BaselineRequestFor(e)); err != nil {
			t.Fatalf("%s: start the full read: %v", what, err)
		}
		pgTestWait(t, what, 2*time.Minute, func() (bool, string) {
			st := sup.Status(e.ID)
			if st.State == "failed" {
				t.Fatalf("%s failed: %s", what, st.LastError)
			}
			return st.State == "succeeded", st.State
		})
	}
	fullRead("the full read")
	first := pgUpdSnapshots(t, snapshots)
	if len(first) != 1 {
		t.Fatalf("after the full read: want one snapshot, got %v", first)
	}
	readAt, _ := pgNkwFooterRead(t, filepath.Join(snapshots, first[0]), pgNkwNoKey)
	mixedReadAt, _ := pgNkwFooterRead(t, filepath.Join(snapshots, first[0]), pgNkwMixed)

	idx, err := sql.Open("mysql", e.DSN)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = idx.Close() })
	// update writes marker into pgnkw_orders after the changes, waits until
	// capture has indexed and checkpointed it, and runs the schedule's
	// update at at.
	// update runs the update; refused, when not "", is what its refusal
	// must say.
	update := func(what string, marker int, at time.Time, refused string) console.BackupScheduleState {
		t.Helper()
		exec1(fmt.Sprintf("INSERT INTO %s VALUES (%d, 'last')", pgNkwOrders, marker))
		pgTestWait(t, what+": the changes indexed and checkpointed", 90*time.Second, func() (bool, string) {
			var last, covered int
			err := idx.QueryRowContext(ctx, `SELECT
				(SELECT COUNT(*) FROM binlog_events WHERE table_name = ? AND pk_values = ?),
				COALESCE((SELECT binlog_position FROM stream_state WHERE id = 1) >= (SELECT MAX(end_pos) FROM binlog_events), 0)`,
				pgNkwOrders, fmt.Sprint(marker)).Scan(&last, &covered)
			if err != nil {
				return false, err.Error()
			}
			return last == 1 && covered == 1, fmt.Sprintf("marker=%d checkpoint_covers=%d", last, covered)
		})
		time.Sleep(1100 * time.Millisecond)
		p, err := e.BackupSchedule.Parse()
		if err != nil {
			t.Fatal(err)
		}
		b.fire(e, p, at)
		var st console.BackupScheduleState
		pgTestWait(t, what+": the scheduled job", 3*time.Minute, func() (bool, string) {
			st = b.ScheduleState(e.ID)
			if st.LastSkipReason != "" {
				t.Fatalf("%s: the schedule skipped its slot: %s", what, st.LastSkipReason)
			}
			return st.Last != nil && !st.Running && st.Last.State != "running", "running"
		})
		b.watchers.Wait()
		sup.postRefresh.Wait()
		st = b.ScheduleState(e.ID)
		if refused != "" {
			if st.Last == nil || st.Last.State != "failed" || !strings.Contains(st.Last.LastError, refused) {
				t.Fatalf("%s: want the update refused for %q, got %+v", what, refused, st.Last)
			}
			return st
		}
		if st.Last == nil || st.Last.State != "succeeded" {
			t.Fatalf("%s: the update did not succeed: %+v", what, st.Last)
		}
		t.Logf("%s: method %q, fell back to a full read at %q (%s)", what, st.LastMethod, st.LastFallbackAt, st.LastFallbackReason)
		return st
	}

	// Changes after the full read, then the update: the tables with no key
	// are published as the full read left them.
	exec1("UPDATE " + pgNkwOrders + " SET status = 'shipped' WHERE id = 1")
	exec1("INSERT INTO " + pgNkwNoKey + " VALUES (3, 'new')")
	exec1("UPDATE " + pgNkwNoKey + " SET status = 'shipped' WHERE id = 1")
	exec1("DELETE FROM " + pgNkwNoKey + " WHERE id = 2")
	exec1("UPDATE " + mixed + " SET status = 'shipped' WHERE id = 1")
	// Changes the index records a shape with no key for: pgnkw_gain gets a
	// key below, and the shape stays the newest the index holds of it.
	exec1("UPDATE " + pgNkwGain + " SET status = 'paid' WHERE id = 1")
	// A change under pgnkw_lose's key, which this update lays beside its
	// file: the copy's rows of it are then newer than the full read.
	exec1("UPDATE " + pgNkwLose + " SET status = 'first' WHERE id = 1")
	st := update("the first update", 999, time.Now().UTC(), "")
	if st.LastMethod != console.BackupMethodRefresh || st.LastFallbackAt != "" {
		t.Fatalf("the first update: method %q, fallback %q (%s); want an update that did not fall back", st.LastMethod, st.LastFallbackAt, st.LastFallbackReason)
	}
	all := pgUpdSnapshots(t, snapshots)
	if len(all) != 2 {
		t.Fatalf("after the update: want two snapshots, got %v", all)
	}
	carriedAt, _ := pgNkwFooterRead(t, filepath.Join(snapshots, all[1]), pgNkwNoKey)
	if !carriedAt.Equal(readAt) {
		t.Fatalf("the table with no key in the update: read at %v, want the full read's %v", carriedAt, readAt)
	}

	// The port.
	f.savePortFile(t, true, "tok")
	srv, runner, err := newPGRouterConsole(f.settings(""), console.SQLPool{Workers: 2, Threads: 2})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(runner.Close)
	fast := false
	if _, err := f.owner.SetSQLMode(e.ID, &fast, nil, nil); err != nil {
		t.Fatal(err)
	}
	srv.RefreshFollowedFiles()
	routes := newPGRouteStats(time.Now(), true)
	router := &pgRouterPort{srv: srv, addr: freeAddr(t), maxConns: 8, poll: 20 * time.Millisecond, out: io.Discard, routes: routes, cost: &pgshim.CostPolicy{}}
	portCtx, stopPort := context.WithCancel(context.Background())
	served := make(chan struct{})
	go func() { _ = router.serve(portCtx); close(served) }()
	defer func() { stopPort(); <-served }()
	waitUntil(t, "the port to open", func() bool { return router.listening() != "" })
	host, portNum, _ := net.SplitHostPort(router.listening())
	dsn := fmt.Sprintf("host=%s port=%s sslmode=disable user=anyone password=tok dbname=pg-nkw", host, portNum)
	reasons := func() map[string]uint64 {
		out := map[string]uint64{}
		for k, v := range routes.doc("").Servers[e.ID].Reasons {
			out[k] = v
		}
		return out
	}
	// run runs stmt on a new connection and returns its answer, the reason
	// the port counted it under, and the notices it was sent.
	run := func(stmt string) (got, reason string, notices []string) {
		t.Helper()
		before := reasons()
		c := pgClient(t, ctx, dsn, &notices)
		got = one(ctx, c, stmt)
		c.Close(context.Background())
		pgTestWait(t, "the port to count "+stmt, 5*time.Second, func() (bool, string) {
			after := reasons()
			for k, v := range after {
				if v > before[k] {
					reason = k
					return true, k
				}
			}
			return false, fmt.Sprint(after)
		})
		return got, reason, notices
	}
	sourceOne := func(stmt string) string {
		t.Helper()
		_, rows, err := pgText(t, source, stmt)
		if err != nil {
			t.Fatal(err)
		}
		var out []string
		for _, r := range rows {
			out = append(out, strings.Join(r, "|"))
		}
		return strings.Join(out, ",")
	}
	// The copy holds paid (the full read's row); the source shipped.
	countNoKey := "SELECT status FROM " + pgNkwNoKey + " WHERE id = 1"

	for _, mode := range []string{"fast", "fresh"} {
		t.Run(mode, func(t *testing.T) {
			if mode == "fresh" {
				fresh := true
				if _, err := f.owner.SetSQLMode(e.ID, &fresh, nil, nil); err != nil {
					t.Fatal(err)
				}
				srv.RefreshFollowedFiles()
			}
			// A table with a key: answered as before, no notice.
			pgTestWait(t, mode+": orders from the copy", 60*time.Second, func() (bool, string) {
				got, reason, notices := run("SELECT status FROM " + pgNkwOrders + " WHERE id = 1")
				return got == "shipped" && reason == pgshim.ReasonAnswersTheSame && len(notices) == 0, fmt.Sprintf("%s %s %q", got, reason, notices)
			})
			// The table with no key: the source's current rows, not the
			// copy's, counted as table_not_captured.
			want := sourceOne(countNoKey)
			if want != "shipped" {
				t.Fatalf("the source's row: %q, want shipped", want)
			}
			if got, reason, _ := run(countNoKey); got != want || reason != pgshim.ReasonTableNotCaptured {
				t.Errorf("%s: the table with no key: %q under %s, want the source's %q under %s", mode, got, reason, want, pgshim.ReasonTableNotCaptured)
			}
			// Joined with the table with a key: the source, whole.
			if _, reason, _ := run("SELECT count(*) FROM " + pgNkwOrders + " o JOIN " + pgNkwNoKey + " n ON n.id = o.id"); reason != pgshim.ReasonTableNotCaptured {
				t.Errorf("%s: the join: %s, want %s", mode, reason, pgshim.ReasonTableNotCaptured)
			}
			// The one whose name has capitals and spaces: the source's
			// current row. On this table the port's screen already sends the
			// statement to the source (veto), which it decides before the
			// list is asked; the SUMMARIZE below is what shows the table
			// listed.
			if got, reason, _ := run("SELECT status FROM " + mixed + " WHERE id = 1"); got != "shipped" || (reason != pgshim.ReasonTableNotCaptured && reason != pgshim.ReasonVeto) {
				t.Errorf("%s: %s: %q under %s, want the source's shipped", mode, mixed, got, reason)
			}
			// SUMMARIZE, a command of the copy's own, is answered there: the
			// notice, once, with the full read's time.
			var notices []string
			c2 := pgClient(t, ctx, dsn, &notices)
			if got := one(ctx, c2, "SUMMARIZE "+pgNkwNoKey); strings.HasPrefix(got, "error") {
				t.Fatalf("%s: SUMMARIZE: %s", mode, got)
			}
			wantNotice := "NOTICE This statement reads public." + pgNkwNoKey + ", which the copy holds as of its last full read (read from the source at " +
				readAt.UTC().Format("2006-01-02 15:04:05 UTC") + "): public." + pgNkwNoKey + " has no primary key, so the changes captured since it was last read cannot be laid over its rows; " +
				"a new full read of the source brings it up to date. SUMMARIZE is a command of the copy's own that your PostgreSQL does not have, so the copy's answer is the one given."
			if !reflect.DeepEqual(notices, []string{wantNotice}) {
				t.Errorf("%s: SUMMARIZE of the table with no key: notices\n%q\nwant\n%q", mode, notices, []string{wantNotice})
			}
			t.Logf("%s: the notice, with real data: %s", mode, strings.Join(notices, " || "))
			// Two tables with no key in one statement: one notice for each.
			notices = nil
			if got := one(ctx, c2, "SUMMARIZE SELECT n.id FROM "+pgNkwNoKey+" n JOIN "+mixed+" m ON m.id = n.id"); strings.HasPrefix(got, "error") {
				t.Fatalf("%s: SUMMARIZE of the join: %s", mode, got)
			}
			if len(notices) != 2 || !strings.Contains(notices[0], "reads public."+pgNkwNoKey+",") ||
				!strings.Contains(notices[1], "reads public."+pgNkwMixed+", which the copy holds as of its last full read (read from the source at "+mixedReadAt.UTC().Format("2006-01-02 15:04:05 UTC")+")") {
				t.Errorf("%s: SUMMARIZE of the two tables with no key: notices %q, want one for each", mode, notices)
			}
			t.Logf("%s: the two notices: %s", mode, strings.Join(notices, " || "))
			// A statement that does not read them: no notice.
			notices = nil
			if got := one(ctx, c2, "SUMMARIZE "+pgNkwOrders); strings.HasPrefix(got, "error") {
				t.Fatalf("%s: SUMMARIZE of orders: %s", mode, got)
			}
			if len(notices) != 0 {
				t.Errorf("%s: SUMMARIZE of the table with a key: notices %q, want none", mode, notices)
			}
			// The table that got a key later is still listed until it is
			// read again (below).
			if _, reason, _ := run("SELECT count(*) FROM " + pgNkwGain); reason != pgshim.ReasonTableNotCaptured {
				t.Errorf("%s: %s before its key: %s, want %s", mode, pgNkwGain, reason, pgshim.ReasonTableNotCaptured)
			}
		})
	}

	// Back to fast mode, where nothing else would say a table is old.
	if _, err := f.owner.SetSQLMode(e.ID, &fast, nil, nil); err != nil {
		t.Fatal(err)
	}
	srv.RefreshFollowedFiles()

	// The key dropped on two tables that had one, a change of each, an
	// update. pgnkw_lose was changed under its key before: an update refuses
	// a key that changed inside its window, as it did before this, so the
	// copy keeps what the first update published. Both are told as tables
	// with no key from then on, by the newer shape capture recorded, though
	// their files' footers still name the key: pgnkw_lose2 with its full
	// read's time, pgnkw_lose, whose rows are the first update's, with none.
	for _, tbl := range []string{pgNkwLose, pgNkwLose2} {
		exec1("ALTER TABLE " + tbl + " DROP CONSTRAINT " + tbl + "_pkey")
		exec1("UPDATE " + tbl + " SET status = 'shipped' WHERE id = 1")
	}
	update("the update after the keys were dropped", 1000, time.Now().UTC().Add(time.Hour), "the table's primary key changed between the snapshot and the requested point")
	srv.RefreshFollowedFiles()
	for _, tbl := range []string{pgNkwLose, pgNkwLose2} {
		pgTestWait(t, tbl+", which lost its key, told as one with none", 60*time.Second, func() (bool, string) {
			got, reason, _ := run("SELECT status FROM " + tbl + " WHERE id = 1")
			return got == "shipped" && reason == pgshim.ReasonTableNotCaptured, got + " " + reason
		})
	}
	const summarizeBecause = "SUMMARIZE is a command of the copy's own that your PostgreSQL does not have, so the copy's answer is the one given."
	// pgnkw_lose2's rows on the copy are its full read's, unless capture
	// recorded its first INSERT (which can land after the read's floor) and
	// the first update laid it over the file: then they are that update's,
	// and the notice gives no time. Which one is read from the file itself.
	lose2At, lose2MD := pgNkwFooterRead(t, filepath.Join(snapshots, all[1]), pgNkwLose2)
	lose2Held := "which the copy holds as of its last full read (read from the source at " + lose2At.UTC().Format("2006-01-02 15:04:05 UTC") + ")"
	if lose2MD.FoldGeneration > 0 {
		lose2Held = "which the copy holds as an earlier read or update of it left it"
	}
	for _, c := range []struct{ table, held string }{
		{pgNkwLose, "which the copy holds as an earlier read or update of it left it"},
		{pgNkwLose2, lose2Held},
	} {
		var notices []string
		lc := pgClient(t, ctx, dsn, &notices)
		if got := one(ctx, lc, "SUMMARIZE "+c.table); strings.HasPrefix(got, "error") {
			t.Fatalf("SUMMARIZE of %s: %s", c.table, got)
		}
		want := "NOTICE This statement reads public." + c.table + ", " + c.held + ": public." + c.table +
			" has no primary key, so the changes captured since it was last read cannot be laid over its rows; a new full read of the source brings it up to date. " + summarizeBecause
		if !reflect.DeepEqual(notices, []string{want}) {
			t.Errorf("SUMMARIZE of %s, which lost its key: notices\n%q\nwant\n%q", c.table, notices, []string{want})
		}
		t.Logf("%s, which lost its key, the notice with real data: %s", c.table, strings.Join(notices, " || "))
	}

	// The key added on the table with none, and a full read: it leaves the
	// list, and the copy answers it, though the newest shape the index holds
	// of it, from before the key, has none and is past the LSN the full read
	// records (its floor, the first full read's here): the full read is
	// newer by the source's clock.
	exec1("ALTER TABLE " + pgNkwGain + " ADD PRIMARY KEY (id)")
	before := len(pgUpdSnapshots(t, snapshots))
	fullRead("the full read after the key was added")
	pgTestWait(t, "the new full read published", 2*time.Minute, func() (bool, string) {
		n := len(pgUpdSnapshots(t, snapshots))
		return n > before && sup.Status(e.ID).State == "succeeded", fmt.Sprintf("%d snapshots, %s", n, sup.Status(e.ID).State)
	})
	srv.RefreshFollowedFiles()
	newest := pgUpdSnapshots(t, snapshots)
	_, gainMD := pgNkwFooterRead(t, filepath.Join(snapshots, newest[len(newest)-1]), pgNkwGain)
	var shapes []string
	if rows, err := idx.QueryContext(ctx, "SELECT snapshot_id, column_name, column_key, COALESCE(pg_seen_lsn, 0) FROM schema_snapshots WHERE table_name = ? ORDER BY snapshot_id", pgNkwGain); err == nil {
		for rows.Next() {
			var id int
			var col, key string
			var lsn uint64
			if rows.Scan(&id, &col, &key, &lsn) == nil {
				shapes = append(shapes, fmt.Sprintf("%d:%s:%s:%d", id, col, key, lsn))
			}
		}
		rows.Close()
	}
	pgTestWait(t, "the table that got a key answered by the copy", 60*time.Second, func() (bool, string) {
		got, reason, notices := run("SELECT status FROM " + pgNkwGain + " WHERE id = 1")
		return got == "paid" && reason == pgshim.ReasonAnswersTheSame && len(notices) == 0,
			fmt.Sprintf("%s %s %q (its file %s: lsn %d, shape %s; the index's shapes %v)", got, reason, notices, newest[len(newest)-1], gainMD.LSN, gainMD.PGRelation, shapes)
	})
	// And the one with none still is not.
	if _, reason, _ := run(countNoKey); reason != pgshim.ReasonTableNotCaptured {
		t.Errorf("after the full read, the table with no key: %s, want %s", reason, pgshim.ReasonTableNotCaptured)
	}
}
