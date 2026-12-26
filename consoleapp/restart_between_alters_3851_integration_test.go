//go:build integration

package consoleapp

import (
	"context"
	"database/sql"
	"fmt"
	"maps"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/console"
	"github.com/dbtrail/dbtrail/internal/reconstruct"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// fillerRows3851 is how many rows are written to orders right after the first
// statement, in transactions of fillerBatch3851: enough for capture to be
// stopped after it read the first statement and before it reaches the second.
const (
	fillerRows3851  = 100000
	fillerBatch3851 = 2000
)

// writeBetween3851 writes, with capture stopped, the first statement, the
// filler rows, the change of row 3 and the second statement.
func writeBetween3851(t *testing.T, src *sql.DB, first, second string) {
	t.Helper()
	testutil.MustExec(t, src, first)
	for from := 0; from < fillerRows3851; from += fillerBatch3851 {
		var b strings.Builder
		b.WriteString("INSERT INTO orders (id, val, n) VALUES ")
		for i := range fillerBatch3851 {
			if i > 0 {
				b.WriteByte(',')
			}
			fmt.Fprintf(&b, "(%d,'f',0)", 1000+from+i)
		}
		testutil.MustExec(t, src, b.String())
	}
	testutil.MustExec(t, src, "UPDATE orders SET n = n + 7 WHERE id = 3")
	testutil.MustExec(t, src, second)
	testutil.MustExec(t, src, "UPDATE orders SET n = n + 1 WHERE id = 4")
}

// restartInTheMiddle3851 starts capture, stops it as soon as it has recorded
// the first statement, checks it had not reached the second, and starts it
// again.
func restartInTheMiddle3851(t *testing.T, ctx context.Context, capture *monitorSupervisor, ent console.ServerEntry, index *sql.DB, srcName, second string) {
	t.Helper()
	if err := capture.Start(ctx, ent); err != nil {
		t.Fatalf("start the capture again: %v", err)
	}
	for deadline := time.Now().Add(60 * time.Second); ; time.Sleep(2 * time.Millisecond) {
		var n int
		_ = index.QueryRow(`SELECT COUNT(*) FROM schema_changes WHERE schema_name = ? AND table_name = 'orders' AND ddl_type = 'ALTER TABLE'`, srcName).Scan(&n)
		if n > 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("capture did not record the first statement")
		}
	}
	if err := capture.Stop(context.Background(), ent.ID); err != nil {
		t.Fatalf("stop the capture in the middle: %v", err)
	}
	var statements, row3, filler int
	if err := index.QueryRow(`SELECT COUNT(*) FROM schema_changes WHERE schema_name = ? AND ddl_query = ?`, srcName, second).Scan(&statements); err != nil {
		t.Fatal(err)
	}
	if err := index.QueryRow(`SELECT COUNT(*) FROM binlog_events WHERE schema_name = ? AND table_name = 'orders' AND pk_values = '3'`, srcName).Scan(&row3); err != nil {
		t.Fatal(err)
	}
	if err := index.QueryRow(`SELECT COUNT(*) FROM binlog_events WHERE schema_name = ? AND table_name = 'orders' AND event_type = 1`, srcName).Scan(&filler); err != nil {
		t.Fatal(err)
	}
	if statements != 0 || row3 != 0 {
		t.Fatalf("capture was stopped too late (the second statement recorded %d times, %d changes of row 3 indexed): the test does not reach a restart between the two", statements, row3)
	}
	t.Logf("capture stopped between the two statements with %d of %d filler rows indexed", filler, fillerRows3851)
	if err := capture.Start(ctx, ent); err != nil {
		t.Fatalf("start the capture after the stop in the middle: %v", err)
	}
}

// Capture is stopped and started again after it read the first statement
// late and before it reaches the second (#3851). What capture held in memory
// for the stretch is gone. Each row written between the two statements is
// then in the index, or capture's record says the table lost changes.
func TestIntegrationCaptureRestartBetweenTwoAlters_3851(t *testing.T) {
	for _, src := range []struct {
		name string
		base func(t *testing.T) string
		mode string
	}{
		{"mysql by position", func(t *testing.T) string { testutil.SkipIfNoMySQL(t); return testutil.BaseDSN() }, "position"},
		{"mysql by gtid", func(t *testing.T) string { return testutil.SkipIfNoGTIDSource(t) }, "gtid"},
		{"mariadb", func(t *testing.T) string { testutil.SkipIfNoMariaDB(t); return testutil.MariaDBBaseDSN() }, ""},
	} {
		for _, c := range []struct {
			name          string
			first, second string
		}{
			{"add then drop", "ALTER TABLE orders ADD COLUMN memo VARCHAR(40) NULL", "ALTER TABLE orders DROP COLUMN memo"},
			{"add then add", "ALTER TABLE orders ADD COLUMN memo VARCHAR(40) NULL", "ALTER TABLE orders ADD COLUMN other INT NULL"},
		} {
			t.Run(src.name+"/"+c.name, func(t *testing.T) {
				r := newCaptureRig3851(t, src.base(t), src.mode)
				r.captured(t)
				if err := r.capture.Stop(context.Background(), r.ent.ID); err != nil {
					t.Fatalf("stop the capture: %v", err)
				}
				first := c.first
				writeBetween3851(t, r.src, first, c.second)
				restartInTheMiddle3851(t, r.ctx, r.capture, r.ent, r.index, r.srcName, c.second)
				r.captured(t)

				var row3, filler int
				if err := r.index.QueryRow(`SELECT COUNT(*) FROM binlog_events WHERE schema_name = ? AND table_name = 'orders' AND pk_values = '3' AND event_type = 2`, r.srcName).Scan(&row3); err != nil {
					t.Fatal(err)
				}
				if err := r.index.QueryRow(`SELECT COUNT(DISTINCT pk_values) FROM binlog_events WHERE schema_name = ? AND table_name = 'orders' AND event_type = 1`, r.srcName).Scan(&filler); err != nil {
					t.Fatal(err)
				}
				var skips sql.NullString
				_ = r.index.QueryRow(`SELECT capture_skips FROM stream_state WHERE id = 1`).Scan(&skips)
				recorded := strings.Contains(skips.String, "column_count_mismatch") && strings.Contains(skips.String, r.srcName+".orders")
				t.Logf("after the restart: %d changes of row 3 and %d of %d filler rows indexed; capture's record of dropped changes: %.400s", row3, filler, fillerRows3851, skips.String)
				if row3 > 1 {
					t.Errorf("the change of row 3 is in the index %d times", row3)
				}
				if (row3 != 1 || filler != fillerRows3851) && !recorded {
					t.Errorf("rows are missing from the index (%d changes of row 3, %d of %d filler rows) and capture's record does not say orders lost changes: %s",
						row3, filler, fillerRows3851, skips.String)
				}
			})
		}
	}
}

// The same end to end, with the real mydumper and the update: after the
// restart in the middle the update succeeds with the copy equal to the
// source, or it refuses orders alone and the read of it leaves the copy equal
// to the source. It never succeeds with a copy that differs.
// Its name keeps it in the part of the package that has mydumper
// (scripts/mysql-integration-shard.sh).
func TestIntegrationChangesBetweenTwoAltersRestart_3851(t *testing.T) {
	for _, c := range []struct {
		name          string
		first, second string
		cols          string
	}{
		{"add then drop", "ALTER TABLE orders ADD COLUMN memo VARCHAR(40) NULL", "ALTER TABLE orders DROP COLUMN memo", "id, val, n"},
		{"add then add", "ALTER TABLE orders ADD COLUMN memo VARCHAR(40) NULL", "ALTER TABLE orders ADD COLUMN other INT NULL", "id, val, n, memo, other"},
	} {
		t.Run(c.name, func(t *testing.T) {
			r := newRereadRig(t)
			r.captured(t)
			if err := r.capture.Stop(context.Background(), r.ent.ID); err != nil {
				t.Fatalf("stop the capture: %v", err)
			}
			writeBetween3851(t, r.src, c.first, c.second)
			restartInTheMiddle3851(t, r.ctx, r.capture, r.ent, r.index, r.srcName, c.second)
			r.captured(t)
			waitReadSaved3757(t, r)

			var skips sql.NullString
			_ = r.index.QueryRow(`SELECT capture_skips FROM stream_state WHERE id = 1`).Scan(&skips)
			t.Logf("capture's record of dropped changes after the restart: %.400s", skips.String)

			st := r.refresh(r.req)
			t.Logf("the update: %q", st.State)
			if st.State != "succeeded" {
				if len(st.RefusedTables) != 1 || st.RefusedTables[0].Verdict != reconstruct.RefreshVerdictRefusedDDL {
					t.Fatalf("the update: %q (%s), refused %+v; want it to succeed, or to refuse orders alone for a read of it", st.State, st.LastError, st.RefusedTables)
				}
				t.Logf("the update refused orders: %.300s", st.RefusedTables[0].Reason)
				if st = r.refresh(r.rereadReq("orders")); st.State != "succeeded" {
					t.Fatalf("the update that reads orders again: %q (%s)", st.State, st.LastError)
				}
			}
			p, _, _, err := reconstruct.FindBaseline(r.ctx, r.local, r.srcName, "orders", time.Now().UTC().Add(time.Minute))
			if err != nil {
				t.Fatalf("FindBaseline: %v", err)
			}
			ddb, err := sql.Open("duckdb", "")
			if err != nil {
				t.Fatal(err)
			}
			defer ddb.Close()
			got := rowsByID3851(t, ddb, fmt.Sprintf("SELECT %s FROM parquet_scan('%s')", c.cols, p))
			want := rowsByID3851(t, r.src, "SELECT "+c.cols+" FROM orders")
			if !maps.Equal(got, want) {
				t.Errorf("the update succeeded and the copy differs from the source: %d rows in the copy, %d on the source; row 3 in the copy %v, on the source %v", len(got), len(want), got[3], want[3])
			}
		})
	}
}
