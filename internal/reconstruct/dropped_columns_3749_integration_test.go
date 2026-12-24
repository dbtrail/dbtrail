//go:build integration

package reconstruct_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/reconstruct"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// The backup of shop.orders (id, flag, status) a fold with a DROP COLUMN in
// its window starts from (#3749).
const orders3749Create = "/*!40101 SET NAMES binary*/;\n" +
	"CREATE TABLE `orders` (\n" +
	"  `id` int NOT NULL,\n" +
	"  `flag` int NOT NULL,\n" +
	"  `status` varchar(32) DEFAULT NULL,\n" +
	"  PRIMARY KEY (`id`)\n" +
	") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;\n"

const orders3749Keyed = "CREATE TABLE `orders` (\n" +
	"  `id` int NOT NULL,\n" +
	"  `flag` int NOT NULL,\n" +
	"  `status` varchar(32) DEFAULT NULL,\n" +
	"  PRIMARY KEY (`id`),\n" +
	"  KEY `ix_flag` (`flag`,`status`),\n" +
	"  KEY `ix_only` (`flag`)\n" +
	") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;\n"

const dropFlag3749 = "ALTER TABLE orders DROP COLUMN flag"

// newFold3749 is the #3520 rig with the table the other way round: the
// backup and the schema snapshot before the window have flag.
func newFold3749(t *testing.T, create string) *fold3520 {
	t.Helper()
	f := newFold3520(t)
	testutil.MustExec(t, f.db, `DELETE FROM schema_snapshots`)
	f.snapshot(t, 1, -time.Hour, true)
	snapDir := filepath.Join(f.root, strings.ReplaceAll(f.h0.Format(time.RFC3339), ":", "-"))
	cols, err := baseline.ParseSchemaText(create)
	if err != nil {
		t.Fatalf("ParseSchemaText: %v", err)
	}
	w, err := baseline.NewWriter(filepath.Join(snapDir, "shop", "orders.parquet"), cols, baseline.WriterConfig{
		Compression: "none", RowGroupSize: 100,
		Metadata: map[string]string{
			baseline.MetaKeyCreateTableSQL:    create,
			baseline.MetaKeyBinlogFile:        "binlog.000001",
			baseline.MetaKeyBinlogPos:         "4",
			baseline.MetaKeySnapshotTimestamp: f.h0.Format(time.RFC3339),
		},
	})
	if err != nil {
		t.Fatalf("baseline.NewWriter: %v", err)
	}
	for _, r := range [][]string{{"1", "10", "a"}, {"2", "20", "b"}, {"3", "30", "c"}, {"4", "40", "d"}} {
		if err := w.WriteRow(r, []bool{false, false, false}); err != nil {
			t.Fatalf("WriteRow: %v", err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	return f
}

// seedWindow3749 records, in binlog order: an UPDATE before the DROP (flag in
// its image), the DROP with its snapshot, an UPDATE and an INSERT after it
// (no flag), and a DELETE.
func seedWindow3749(t *testing.T, f *fold3520) {
	f.event(t, 5*time.Minute, 100, 2, "2", `{"id":2,"flag":21,"status":"b-before"}`)
	f.ddl(t, 10*time.Minute, 250, dropFlag3749, 2)
	f.snapshot(t, 2, 10*time.Minute, false)
	f.event(t, 15*time.Minute, 400, 2, "3", `{"id":3,"status":"c-after"}`)
	f.event(t, 16*time.Minute, 500, 1, "7", `{"id":7,"status":"g-after"}`)
	f.event(t, 17*time.Minute, 600, 3, "4", "")
}

// state3749 reads the newest copy of shop.orders as "id=status", the names
// of its columns, and its CREATE TABLE.
func state3749(t *testing.T, f *fold3520, at time.Duration) (rowsOut, columns []string, create string) {
	t.Helper()
	ctx := context.Background()
	base, _, _, err := reconstruct.FindBaseline(ctx, f.root, "shop", "orders", f.h0.Add(at))
	if err != nil {
		t.Fatalf("FindBaseline: %v", err)
	}
	md, err := baseline.ReadParquetMetadata(base)
	if err != nil {
		t.Fatalf("read footer: %v", err)
	}
	ddb, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatalf("open duckdb: %v", err)
	}
	defer ddb.Close()
	src := fmt.Sprintf("read_parquet('%s')", base)
	if chain, err := baseline.ListTableDelta(ctx, base); err == nil && chain != nil {
		posdel, upserts := baseline.TableDeltaGlobs(base)
		src = "(" + baseline.TableDeltaStateSQL("'"+base+"'", "'"+posdel+"'", "'"+upserts+"'", base, "") + ")"
	}
	rows, err := ddb.Query("SELECT * FROM " + src)
	if err != nil {
		t.Fatalf("read %s: %v", base, err)
	}
	defer rows.Close()
	if columns, err = rows.Columns(); err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		vals := make([]any, len(columns))
		ptrs := make([]any, len(columns))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			t.Fatalf("scan: %v", err)
		}
		var id, status any
		for i, c := range columns {
			switch c {
			case "id":
				id = vals[i]
			case "status":
				status = vals[i]
			}
		}
		rowsOut = append(rowsOut, fmt.Sprintf("%v=%v", id, status))
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterate: %v", err)
	}
	sort.Strings(rowsOut)
	return rowsOut, columns, md.CreateTableSQL
}

// TestFold_droppedColumnLeavesTheCopy_3749 is #3749 through the real fold: an
// update whose window holds a DROP COLUMN publishes, without the column in
// the file or in its CREATE TABLE, with the rows changed before and after it.
// The update after that one publishes as usual. With table deltas on, the
// table is rewritten from the copy and a chain starts again from it.
func TestFold_droppedColumnLeavesTheCopy_3749(t *testing.T) {
	testutil.SkipIfNoMySQL(t)
	for _, deltas := range []bool{false, true} {
		t.Run(map[bool]string{false: "deltas_off", true: "deltas_on"}[deltas], func(t *testing.T) {
			f := newFold3749(t, orders3749Create)
			seedWindow3749(t, f)
			reps, failures, err := f.run(t, 30*time.Minute, deltas)
			if err != nil || len(failures) > 0 {
				t.Fatalf("first update: err=%v failures=%+v", err, failures)
			}
			if deltas && (len(reps) != 1 || !strings.Contains(reps[0].DeltaCompacted, "flag dropped")) {
				t.Errorf("with deltas on the table must be rewritten for the dropped column; report: %+v", reps)
			}
			got, columns, create := state3749(t, f, 30*time.Minute)
			if want := []string{"1=a", "2=b-before", "3=c-after", "7=g-after"}; !equalStrings(got, want) {
				t.Errorf("after the DROP: state = %v, want %v", got, want)
			}
			if !equalStrings(columns, []string{"id", "status"}) {
				t.Errorf("the copy's columns = %v", columns)
			}
			if strings.Contains(create, "flag") || !strings.HasPrefix(create, "/*!40101 SET NAMES binary*/;\nCREATE TABLE `orders` (\n") ||
				!strings.Contains(create, "  `status` varchar(32) DEFAULT NULL,\n  PRIMARY KEY (`id`)\n)") {
				t.Errorf("published CREATE TABLE:\n%s", create)
			}

			f.event(t, 40*time.Minute, 800, 2, "1", `{"id":1,"status":"a2"}`)
			reps, failures, err = f.run(t, 50*time.Minute, deltas)
			if err != nil || len(failures) > 0 {
				t.Fatalf("second update: err=%v failures=%+v", err, failures)
			}
			if deltas && (len(reps) != 1 || !reps[0].TableDelta || reps[0].DeltaCompacted != "") {
				t.Errorf("the second update must extend the new chain, not rewrite: %+v", reps)
			}
			got, columns, _ = state3749(t, f, 50*time.Minute)
			if want := []string{"1=a2", "2=b-before", "3=c-after", "7=g-after"}; !equalStrings(got, want) || !equalStrings(columns, []string{"id", "status"}) {
				t.Errorf("second update: state = %v, columns %v", got, columns)
			}
		})
	}
}

// The table had no row change in the window, only the DROP. With
// carry-forward on, the previous file must not be carried as it is.
func TestFold_droppedColumnNoRowChanged_3749(t *testing.T) {
	testutil.SkipIfNoMySQL(t)
	for _, deltas := range []bool{false, true} {
		t.Run(map[bool]string{false: "deltas_off", true: "deltas_on"}[deltas], func(t *testing.T) {
			f := newFold3749(t, orders3749Create)
			f.ddl(t, 10*time.Minute, 250, dropFlag3749, 2)
			f.snapshot(t, 2, 10*time.Minute, false)
			testutil.InsertEvent(t, f.db, "binlog.000001", 400, 500, f.stamp(15*time.Minute), nil,
				"shop", "other", 1, "1", nil, nil, []byte(`{"id":1}`))
			_, failures, err := f.runCfg(t, 30*time.Minute, deltas, true)
			if err != nil || len(failures) > 0 {
				t.Fatalf("update: err=%v failures=%+v", err, failures)
			}
			got, columns, create := state3749(t, f, 30*time.Minute)
			if want := []string{"1=a", "2=b", "3=c", "4=d"}; !equalStrings(got, want) || !equalStrings(columns, []string{"id", "status"}) {
				t.Errorf("state = %v, columns %v", got, columns)
			}
			if strings.Contains(create, "flag") {
				t.Errorf("published CREATE TABLE still has flag:\n%s", create)
			}
		})
	}
}

// A key named the dropped column: the copy takes the definition capture
// recorded after the statement (#3757), which has the key as the server
// left it.
func TestFold_droppedColumnOfAKey_3749(t *testing.T) {
	testutil.SkipIfNoMySQL(t)
	const after = "CREATE TABLE `orders` (\n" +
		"  `id` int NOT NULL,\n" +
		"  `status` varchar(32) DEFAULT NULL,\n" +
		"  PRIMARY KEY (`id`),\n" +
		"  KEY `ix_flag` (`status`)\n" +
		") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4"
	for _, deltas := range []bool{false, true} {
		t.Run(map[bool]string{false: "deltas_off", true: "deltas_on"}[deltas], func(t *testing.T) {
			f := newFold3749(t, orders3749Keyed)
			seedWindow3749(t, f)
			testutil.MustExec(t, f.db, `UPDATE schema_changes SET table_definition = ?, definition_read_file = 'binlog.000001', definition_read_pos = 260
				WHERE ddl_query = ?`, after, dropFlag3749)
			_, failures, err := f.run(t, 30*time.Minute, deltas)
			if err != nil || len(failures) > 0 {
				t.Fatalf("update: err=%v failures=%+v", err, failures)
			}
			got, columns, create := state3749(t, f, 30*time.Minute)
			if want := []string{"1=a", "2=b-before", "3=c-after", "7=g-after"}; !equalStrings(got, want) || !equalStrings(columns, []string{"id", "status"}) {
				t.Errorf("state = %v, columns %v", got, columns)
			}
			if !strings.Contains(create, "KEY `ix_flag` (`status`)\n") || strings.Contains(create, "ix_only") || strings.Contains(create, "`flag`") {
				t.Errorf("published CREATE TABLE is not the recorded one:\n%s", create)
			}
		})
	}
}

// What cannot be proven keeps the refusal, which still names the column and
// now says why.
func TestFold_droppedColumnStillRefused_3749(t *testing.T) {
	testutil.SkipIfNoMySQL(t)
	for _, tc := range []struct {
		name   string
		create string
		seed   func(t *testing.T, f *fold3520)
		want   string
	}{
		{"a key names it and no definition is recorded", orders3749Keyed, seedWindow3749, "that this update can use: capture recorded no definition with the newest schema change"},
		{"a key names it and capture has not saved its read of the definition", orders3749Keyed, func(t *testing.T, f *fold3520) {
			seedWindow3749(t, f)
			testutil.MustExec(t, f.db, `UPDATE schema_changes SET table_definition = 'CREATE TABLE x', definition_read_file = 'binlog.000001', definition_read_pos = 900000
				WHERE ddl_query = ?`, dropFlag3749)
		}, "that this update can use: capture"},
		{"a unique key has it", strings.Replace(orders3749Keyed, "  KEY `ix_only`", "  UNIQUE KEY `ix_only`", 1), seedWindow3749, "flag is part of a unique key"},
		{"the statement does more", orders3749Create, func(t *testing.T, f *fold3520) {
			f.event(t, 5*time.Minute, 100, 2, "2", `{"id":2,"flag":21,"status":"b-before"}`)
			f.ddl(t, 10*time.Minute, 250, "ALTER TABLE orders DROP COLUMN flag, ADD INDEX ix (status)", 2)
			f.snapshot(t, 2, 10*time.Minute, false)
			f.event(t, 15*time.Minute, 400, 2, "3", `{"id":3,"status":"c-after"}`)
		}, "does more than drop columns"},
		{"another statement in the window", orders3749Create, func(t *testing.T, f *fold3520) {
			seedWindow3749(t, f)
			f.ddl(t, 12*time.Minute, 350, "ALTER TABLE orders ADD INDEX ix (status)", nil)
		}, "does more than drop columns"},
		{"capture has not passed the DROP", orders3749Create, func(t *testing.T, f *fold3520) {
			f.event(t, 5*time.Minute, 100, 2, "2", `{"id":2,"flag":21,"status":"b-before"}`)
			f.ddl(t, 10*time.Minute, 900, dropFlag3749, 2)
			f.snapshot(t, 2, 10*time.Minute, false)
		}, "capture has not passed"},
		{"no record of the DROP", orders3749Create, func(t *testing.T, f *fold3520) {
			f.event(t, 5*time.Minute, 100, 2, "2", `{"id":2,"flag":21,"status":"b-before"}`)
			f.snapshot(t, 2, 10*time.Minute, false)
			f.event(t, 15*time.Minute, 400, 2, "3", `{"id":3,"status":"c-after"}`)
		}, "no ALTER TABLE recorded inside the window drops flag"},
		{"the DROP's snapshot still has the column", orders3749Create, func(t *testing.T, f *fold3520) {
			f.event(t, 5*time.Minute, 100, 2, "2", `{"id":2,"flag":21,"status":"b-before"}`)
			f.ddl(t, 10*time.Minute, 250, dropFlag3749, 2)
			f.snapshot(t, 2, 10*time.Minute, true)
			f.snapshot(t, 3, 12*time.Minute, false)
			f.event(t, 15*time.Minute, 400, 2, "3", `{"id":3,"status":"c-after"}`)
		}, "does not show the table as that statement left it"},
		{"the DROP's snapshot failed", orders3749Create, func(t *testing.T, f *fold3520) {
			f.event(t, 5*time.Minute, 100, 2, "2", `{"id":2,"flag":21,"status":"b-before"}`)
			f.ddl(t, 10*time.Minute, 250, dropFlag3749, nil)
			f.snapshot(t, 2, 12*time.Minute, false)
			f.event(t, 15*time.Minute, 400, 2, "3", `{"id":3,"status":"c-after"}`)
		}, "capture took no schema snapshot"},
		{"capture dropped changes of the table", orders3749Create, func(t *testing.T, f *fold3520) {
			seedWindow3749(t, f)
			f.captureState(t, "mysql", 100000, `{"column_count_mismatch":{"count":1,"last_at":"2026-01-01T00:00:00Z","last_file":"binlog.000001","last_pos":300,"tables":["shop.orders"]}}`)
		}, "capture dropped row changes"},
		{"capture has not saved its position past the update", orders3749Create, func(t *testing.T, f *fold3520) {
			seedWindow3749(t, f)
			f.captureState(t, "mysql", 300, "{}")
		}, "capture has saved its position up to"},
		{"a MariaDB source", orders3749Create, func(t *testing.T, f *fold3520) {
			seedWindow3749(t, f)
			f.captureState(t, "mariadb", 100000, "{}")
		}, "MariaDB"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFold3749(t, tc.create)
			tc.seed(t, f)
			_, failures, err := f.run(t, 30*time.Minute, true)
			var msg string
			switch {
			case err != nil:
				msg = err.Error()
				if !errors.Is(err, reconstruct.ErrSchemaChanged) {
					t.Errorf("err is not ErrSchemaChanged: %v", err)
				}
			case len(failures) == 1:
				msg = failures[0].Err.Error()
				if !errors.Is(failures[0].Err, reconstruct.ErrSchemaChanged) {
					t.Errorf("failure is not ErrSchemaChanged: %v", failures[0].Err)
				}
			default:
				t.Fatalf("published; want a refusal saying %q", tc.want)
			}
			t.Logf("refusal: %s", msg)
			if !strings.Contains(msg, "flag") || !strings.Contains(msg, tc.want) {
				t.Errorf("refusal = %q, want it to name flag and say %q", msg, tc.want)
			}
		})
	}
}
