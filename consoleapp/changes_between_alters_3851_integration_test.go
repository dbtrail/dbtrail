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
	"github.com/dbtrail/dbtrail/internal/indexer"
	"github.com/dbtrail/dbtrail/internal/reconstruct"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// Two ALTER TABLE that change the number of columns, and a row changed
// between them, all written while capture is stopped (#3851), end to end:
// the real mydumper, capture and fold. When capture reads the first
// statement the source has already run the second, so the schema snapshot it
// takes shows the table as the second left it, and the row between the two
// has another number of columns. The row change must reach the index, and
// the copy must end equal to the source.
func TestIntegrationChangesBetweenTwoAlters_3851(t *testing.T) {
	for _, c := range []struct {
		name          string
		first, second string
		between       string
		cols          string
		// dropped: capture cannot work out the table's columns after the
		// first statement, so the change is dropped as before, and the
		// update must refuse the table.
		dropped bool
	}{
		{"add then drop", "ALTER TABLE orders ADD COLUMN memo VARCHAR(40) NULL", "ALTER TABLE orders DROP COLUMN memo",
			"UPDATE orders SET n = n + 7, memo = 'm' WHERE id = 3", "id, val, n", false},
		{"add then add", "ALTER TABLE orders ADD COLUMN memo VARCHAR(40) NULL", "ALTER TABLE orders ADD COLUMN other INT NULL",
			"UPDATE orders SET n = n + 7, memo = 'm' WHERE id = 3", "id, val, n, memo, other", false},
		{"add in the middle then add", "ALTER TABLE orders ADD COLUMN memo VARCHAR(40) NULL AFTER id", "ALTER TABLE orders ADD COLUMN other INT NULL",
			"UPDATE orders SET n = n + 7, memo = 'm' WHERE id = 3", "id, val, n, memo, other", false},
		{"drop then add", "ALTER TABLE orders DROP COLUMN val", "ALTER TABLE orders ADD COLUMN memo VARCHAR(40) NULL",
			"UPDATE orders SET n = n + 7 WHERE id = 3", "id, n, memo", false},
		// The first statement is not of the table at all: any statement
		// capture takes a snapshot for does it.
		{"another table's statement then add", "CREATE TABLE extra3851 (id BIGINT PRIMARY KEY)", "ALTER TABLE orders ADD COLUMN memo VARCHAR(40) NULL",
			"UPDATE orders SET n = n + 7 WHERE id = 3", "id, val, n, memo", false},
		{"another table's statement then drop", "ALTER TABLE items ADD COLUMN memo VARCHAR(40) NULL", "ALTER TABLE orders DROP COLUMN val",
			"UPDATE orders SET n = n + 7 WHERE id = 3", "id, n", false},
		{"modify then add", "ALTER TABLE orders MODIFY val VARCHAR(80) NOT NULL", "ALTER TABLE orders ADD COLUMN other INT NULL",
			"UPDATE orders SET n = n + 7 WHERE id = 3", "id, val, n, other", false},
		// A statement capture does not read in full, undone by the second:
		// the table ends with the columns the copy has, and nothing but
		// capture's record says a change is missing.
		{"add with an index then drop", "ALTER TABLE orders ADD COLUMN memo VARCHAR(40) NULL, ADD INDEX by_n (n)", "ALTER TABLE orders DROP COLUMN memo",
			"UPDATE orders SET n = n + 7 WHERE id = 3", "id, val, n", true},
	} {
		t.Run(c.name, func(t *testing.T) {
			r := newRereadRig(t)
			r.captured(t)
			if err := r.capture.Stop(context.Background(), r.ent.ID); err != nil {
				t.Fatalf("stop the capture: %v", err)
			}
			testutil.MustExec(t, r.src, c.first)
			testutil.MustExec(t, r.src, c.between)
			testutil.MustExec(t, r.src, c.second)
			testutil.MustExec(t, r.src, "UPDATE orders SET n = n + 1 WHERE id = 4")
			if err := r.capture.Start(r.ctx, r.ent); err != nil {
				t.Fatalf("start the capture again: %v", err)
			}
			r.captured(t)
			waitReadSaved3757(t, r)

			var changes int
			if err := r.index.QueryRow(`SELECT COUNT(*) FROM binlog_events WHERE schema_name = ? AND table_name = 'orders' AND pk_values = '3' AND event_type = 2`,
				r.srcName).Scan(&changes); err != nil {
				t.Fatal(err)
			}
			var skips sql.NullString
			_ = r.index.QueryRow(`SELECT capture_skips FROM stream_state WHERE id = 1`).Scan(&skips)
			if c.dropped && (changes != 0 || !strings.Contains(skips.String, "column_count_mismatch")) {
				t.Fatalf("the index holds %d changes of row 3 and capture's record is %s: the test does not reach a dropped change", changes, skips.String)
			}
			if !c.dropped && changes != 1 {
				t.Errorf("the index holds %d changes of row 3, want the 1 written between the two statements (capture's record of dropped changes: %s)", changes, skips.String)
			}

			// However many updates it takes (a changed shape is read again),
			// the copy must never be published as updated and differ.
			st := r.refresh(r.req)
			if c.dropped && st.State == "succeeded" {
				t.Fatalf("the update succeeded over a change capture dropped")
			}
			if st.State != "succeeded" {
				// Refused for the table alone, and read again alone.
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
				t.Errorf("the update succeeded and the copy differs from the source: row 3 in the copy %v, on the source %v", got[3], want[3])
			}
		})
	}
}

// The same with capture alone, against each kind of source: MySQL followed
// by position, MySQL followed by GTID, and MariaDB. The row changed between
// the two statements must be in the index, under the columns the table had
// then, and capture must have dropped nothing.
func TestIntegrationCaptureBetweenTwoAlters_3851(t *testing.T) {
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
			want          string // the columns of the row change between them
		}{
			{"add then drop", "ALTER TABLE orders ADD COLUMN memo VARCHAR(40) NULL", "ALTER TABLE orders DROP COLUMN memo", "id,n,val"},
			{"add then add", "ALTER TABLE orders ADD COLUMN memo VARCHAR(40) NULL AFTER id", "ALTER TABLE orders ADD COLUMN other INT NULL", "id,memo,n,val"},
			{"drop then add", "ALTER TABLE orders DROP COLUMN val", "ALTER TABLE orders ADD COLUMN memo VARCHAR(40) NULL", "id,n"},
			{"another table's statement then add", "CREATE TABLE extra3851 (id BIGINT PRIMARY KEY)", "ALTER TABLE orders ADD COLUMN memo VARCHAR(40) NULL", "id,n,val"},
		} {
			t.Run(src.name+"/"+c.name, func(t *testing.T) {
				r := newCaptureRig3851(t, src.base(t), src.mode)
				r.captured(t)
				if err := r.capture.Stop(context.Background(), r.ent.ID); err != nil {
					t.Fatalf("stop the capture: %v", err)
				}
				testutil.MustExec(t, r.src, c.first)
				testutil.MustExec(t, r.src, "UPDATE orders SET n = n + 7 WHERE id = 3")
				testutil.MustExec(t, r.src, c.second)
				testutil.MustExec(t, r.src, "UPDATE orders SET n = n + 1 WHERE id = 4")
				if err := r.capture.Start(r.ctx, r.ent); err != nil {
					t.Fatalf("start the capture again: %v", err)
				}
				r.captured(t)
				r.wantRow3(t, c.want)
			})
		}
	}
}

// The statements one after the other with capture running: whether capture
// reads the first before the source runs the second is a matter of
// milliseconds, and either way no row change may be dropped.
func TestIntegrationCaptureBetweenTwoAltersUpToDate_3851(t *testing.T) {
	testutil.SkipIfNoMySQL(t)
	r := newCaptureRig3851(t, testutil.BaseDSN(), "position")
	const rounds = 30
	for i := range rounds {
		testutil.MustExec(t, r.src, "ALTER TABLE orders ADD COLUMN memo VARCHAR(40) NULL")
		testutil.MustExec(t, r.src, fmt.Sprintf("UPDATE orders SET n = %d WHERE id = 3", 100+i))
		testutil.MustExec(t, r.src, "ALTER TABLE orders DROP COLUMN memo")
	}
	r.captured(t)
	var changes int
	if err := r.index.QueryRow(`SELECT COUNT(*) FROM binlog_events WHERE schema_name = ? AND table_name = 'orders' AND pk_values = '3' AND event_type = 2`,
		r.srcName).Scan(&changes); err != nil {
		t.Fatal(err)
	}
	var skips sql.NullString
	_ = r.index.QueryRow(`SELECT capture_skips FROM stream_state WHERE id = 1`).Scan(&skips)
	t.Logf("%d of %d row changes are in the index; capture's record of dropped changes: %s", changes, rounds, skips.String)
	if changes != rounds {
		t.Errorf("the index holds %d of the %d row changes written between an ADD COLUMN and its DROP COLUMN", changes, rounds)
	}
}

type captureRig3851 struct {
	ctx        context.Context
	src, index *sql.DB
	srcName    string
	capture    *monitorSupervisor
	ent        console.ServerEntry
	beat       int
}

func newCaptureRig3851(t *testing.T, sourceBase, mode string) *captureRig3851 {
	t.Helper()
	testutil.SkipIfNoMySQL(t)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	srcName := fmt.Sprintf("alters_3851_%d", time.Now().UnixNano())
	root, err := sql.Open("mysql", sourceBase+"/?parseTime=true")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = root.Exec("DROP DATABASE IF EXISTS `" + srcName + "`"); root.Close() })
	testutil.MustExec(t, root, "CREATE DATABASE `"+srcName+"`")
	src, err := sql.Open("mysql", sourceBase+"/"+srcName+"?parseTime=true")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { src.Close() })
	testutil.MustExec(t, src, "CREATE TABLE orders (id BIGINT PRIMARY KEY, val VARCHAR(40) NOT NULL, n INT NOT NULL)")
	for i := 1; i <= 5; i++ {
		testutil.MustExec(t, src, fmt.Sprintf("INSERT INTO orders VALUES (%d, 'seed', 0)", i))
	}
	testutil.MustExec(t, src, "CREATE TABLE beat (id BIGINT PRIMARY KEY)")

	index, indexName := testutil.CreateTestDB(t)
	testutil.InitIndexTables(t, index)
	if err := indexer.EnsureSchema(index); err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	var hours []time.Time
	for h := now.Truncate(time.Hour).Add(-3 * time.Hour); !h.After(now.Add(2 * time.Hour)); h = h.Add(time.Hour) {
		hours = append(hours, h)
	}
	testutil.SetupPartitionedTable(t, index, indexName, hours)
	reg, err := console.LoadRegistry(t.TempDir() + "/servers.yaml")
	if err != nil {
		t.Fatal(err)
	}
	ent, err := reg.Add(console.ServerEntry{Name: "alters-3851", DSN: testutil.IntegrationDSN(indexName), SourceDSN: sourceBase + "/",
		Schemas: srcName, BaselineDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	capture := newMonitorSupervisor(ctx, testutil.IntegrationDSN(indexName), nil, nil)
	if err := capture.Start(ctx, ent); err != nil {
		t.Fatalf("start the capture: %v", err)
	}
	t.Cleanup(func() { _ = capture.Stop(context.Background(), ent.ID) })
	waitStreamLive(t, src, index, srcName, "beat", "id")
	if mode != "" {
		var got string
		if err := index.QueryRow("SELECT mode FROM stream_state WHERE id = 1").Scan(&got); err != nil || got != mode {
			t.Fatalf("the stream follows the source by %q (%v), want %s", got, err, mode)
		}
	}
	return &captureRig3851{ctx: ctx, src: src, index: index, srcName: srcName, capture: capture, ent: ent}
}

func (r *captureRig3851) captured(t *testing.T) {
	t.Helper()
	r.beat++
	testutil.MustExec(t, r.src, fmt.Sprintf("INSERT INTO beat VALUES (%d)", r.beat))
	for deadline := time.Now().Add(60 * time.Second); ; time.Sleep(100 * time.Millisecond) {
		var n int
		_ = r.index.QueryRow("SELECT COUNT(*) FROM binlog_events WHERE schema_name = ? AND table_name = 'beat' AND pk_values = ?", r.srcName, fmt.Sprint(r.beat)).Scan(&n)
		if n > 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("capture did not reach the last write")
		}
	}
}

// wantRow3 checks the one change of row 3: in the index, with n = 7, under
// the columns named (sorted, comma-separated), and nothing dropped.
func (r *captureRig3851) wantRow3(t *testing.T, cols string) {
	t.Helper()
	var skips sql.NullString
	_ = r.index.QueryRow(`SELECT capture_skips FROM stream_state WHERE id = 1`).Scan(&skips)
	rows, err := r.index.Query(`SELECT JSON_EXTRACT(row_after, '$.n'), (SELECT GROUP_CONCAT(k ORDER BY k) FROM JSON_TABLE(JSON_KEYS(row_after), '$[*]' COLUMNS (k VARCHAR(64) PATH '$')) jt)
		FROM binlog_events WHERE schema_name = ? AND table_name = 'orders' AND pk_values = '3' AND event_type = 2`, r.srcName)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	n := 0
	for rows.Next() {
		var val, keys sql.NullString
		if err := rows.Scan(&val, &keys); err != nil {
			t.Fatal(err)
		}
		n++
		if val.String != "7" || keys.String != cols {
			t.Errorf("the change of row 3 has n = %s under columns %s, want 7 under %s", val.String, keys.String, cols)
		}
	}
	if n != 1 {
		t.Errorf("the index holds %d changes of row 3, want 1 (capture's record of dropped changes: %s)", n, skips.String)
	}
	if strings.Contains(skips.String, "column_count_mismatch") {
		t.Errorf("capture dropped row changes: %s", skips.String)
	}
}

// rowsByID3851 reads q, whose first column is the id, as text by id.
func rowsByID3851(t *testing.T, db *sql.DB, q string) map[int64]string {
	t.Helper()
	rows, err := db.Query(q)
	if err != nil {
		t.Fatalf("%s: %v", q, err)
	}
	defer rows.Close()
	cols, err := rows.Columns()
	if err != nil {
		t.Fatal(err)
	}
	out := map[int64]string{}
	for rows.Next() {
		vals := make([]any, len(cols))
		ptrs := make([]any, len(cols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			t.Fatalf("scan: %v", err)
		}
		line := ""
		for i, v := range vals {
			if b, ok := v.([]byte); ok {
				v = string(b)
			}
			line += fmt.Sprintf("%s=%v ", cols[i], v)
		}
		var id int64
		if _, err := fmt.Sscan(fmt.Sprint(vals[0]), &id); err != nil {
			t.Fatalf("id %v: %v", vals[0], err)
		}
		out[id] = line
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}
