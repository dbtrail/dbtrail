//go:build integration

package reconstruct_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/reconstruct"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

const (
	widenFlag3749   = "ALTER TABLE orders MODIFY COLUMN flag BIGINT NOT NULL"
	widenStatus3749 = "ALTER TABLE orders MODIFY status VARCHAR(64) NULL DEFAULT 'new'"
	widenID3749     = "ALTER TABLE orders MODIFY id BIGINT NOT NULL"
)

// snapshotWidened3749 records schema snapshot id with each column in types
// (name -> data type, column type) under that type.
func snapshotWidened3749(t *testing.T, f *fold3520, id int, at time.Duration, types map[string][2]string) {
	t.Helper()
	f.snapshot(t, id, at, true)
	for name, ty := range types {
		testutil.MustExec(t, f.db, `UPDATE schema_snapshots SET data_type = ?, column_type = ? WHERE snapshot_id = ? AND column_name = ?`, ty[0], ty[1], id, name)
	}
}

// columnType3749 is the type the newest copy's base file stores column in,
// as DuckDB names it.
func columnType3749(t *testing.T, f *fold3520, at time.Duration, column string) string {
	t.Helper()
	base, _, _, err := reconstruct.FindBaseline(context.Background(), f.root, "shop", "orders", f.h0.Add(at))
	if err != nil {
		t.Fatalf("FindBaseline: %v", err)
	}
	ddb, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatalf("open duckdb: %v", err)
	}
	defer ddb.Close()
	var typ string
	if err := ddb.QueryRow(fmt.Sprintf("SELECT column_type FROM (DESCRIBE SELECT * FROM read_parquet('%s')) WHERE column_name = ?", base), column).Scan(&typ); err != nil {
		t.Fatalf("describe %s: %v", base, err)
	}
	return typ
}

var flagBigint3749 = map[string][2]string{"flag": {"bigint", "bigint"}}

// seedWiden3749 records, in binlog order: an UPDATE before the MODIFY, the
// MODIFY with its snapshot, an UPDATE and an INSERT after it with values no
// INT holds, and a DELETE.
func seedWiden3749(t *testing.T, f *fold3520) {
	f.event(t, 5*time.Minute, 100, 2, "2", `{"id":2,"flag":21,"status":"b-before"}`)
	f.ddl(t, 10*time.Minute, 250, widenFlag3749, 2)
	snapshotWidened3749(t, f, 2, 10*time.Minute, flagBigint3749)
	f.event(t, 15*time.Minute, 400, 2, "3", `{"id":3,"flag":5000000000,"status":"c-after"}`)
	f.event(t, 16*time.Minute, 500, 1, "7", `{"id":7,"flag":-5000000000,"status":"g-after"}`)
	f.event(t, 17*time.Minute, 600, 3, "4", "")
}

// TestFold_widenedColumn_3749 is the widening of #3749 through the real
// fold: an update whose window holds a MODIFY from INT to BIGINT publishes,
// with the column as BIGINT in the file and in its CREATE TABLE, the values
// of the rows the window did not touch and of the rows changed before the
// statement as they were, and values past INT's range for the rows changed
// after it. The update after that one publishes as usual. With table deltas
// on, the table is rewritten from the copy and a chain starts again from it.
func TestFold_widenedColumn_3749(t *testing.T) {
	testutil.SkipIfNoMySQL(t)
	for _, deltas := range []bool{false, true} {
		t.Run(map[bool]string{false: "deltas_off", true: "deltas_on"}[deltas], func(t *testing.T) {
			f := newFold3749(t, orders3749Create)
			seedWiden3749(t, f)
			reps, failures, err := f.run(t, 30*time.Minute, deltas)
			if err != nil || len(failures) > 0 {
				t.Fatalf("first update: err=%v failures=%+v", err, failures)
			}
			if deltas && (len(reps) != 1 || !strings.Contains(reps[0].DeltaCompacted, "the type of column(s) flag (int to bigint) changed")) {
				t.Errorf("with deltas on the table must be rewritten for the widened column; report: %+v", reps)
			}
			got, columns, create := stateOf3749(t, f, 30*time.Minute, "flag")
			if want := []string{"1=10/a", "2=21/b-before", "3=5000000000/c-after", "7=-5000000000/g-after"}; !equalStrings(got, want) {
				t.Errorf("after the MODIFY: state = %v, want %v", got, want)
			}
			if !equalStrings(columns, []string{"flag", "id", "status"}) {
				t.Errorf("the copy's columns = %v", columns)
			}
			if !strings.HasPrefix(create, "/*!40101 SET NAMES binary*/;\nCREATE TABLE `orders` (\n") ||
				!strings.Contains(create, "  `id` int NOT NULL,\n  `flag` bigint NOT NULL,\n  `status` varchar(32) DEFAULT NULL,\n  PRIMARY KEY (`id`)\n)") {
				t.Errorf("published CREATE TABLE:\n%s", create)
			}
			if typ := columnType3749(t, f, 30*time.Minute, "flag"); typ != "BIGINT" {
				t.Errorf("flag is stored as %s in the new file, want BIGINT", typ)
			}

			f.event(t, 40*time.Minute, 800, 2, "1", `{"id":1,"flag":9000000000,"status":"a2"}`)
			reps, failures, err = f.run(t, 50*time.Minute, deltas)
			if err != nil || len(failures) > 0 {
				t.Fatalf("second update: err=%v failures=%+v", err, failures)
			}
			if deltas && (len(reps) != 1 || !reps[0].TableDelta || reps[0].DeltaCompacted != "") {
				t.Errorf("the second update must extend the new chain, not rewrite: %+v", reps)
			}
			got, _, _ = stateOf3749(t, f, 50*time.Minute, "flag")
			if want := []string{"1=9000000000/a2", "2=21/b-before", "3=5000000000/c-after", "7=-5000000000/g-after"}; !equalStrings(got, want) {
				t.Errorf("second update: state = %v, want %v", got, want)
			}
		})
	}
}

// The primary key's column and a VARCHAR, in two statements of one window:
// rows are still told apart by the key, a key past INT's range is a new
// row, and the VARCHAR's new line is the statement's.
func TestFold_widenedKeyAndVarchar_3749(t *testing.T) {
	testutil.SkipIfNoMySQL(t)
	for _, deltas := range []bool{false, true} {
		t.Run(map[bool]string{false: "deltas_off", true: "deltas_on"}[deltas], func(t *testing.T) {
			f := newFold3749(t, orders3749Create)
			f.event(t, 5*time.Minute, 100, 2, "2", `{"id":2,"flag":21,"status":"b-before"}`)
			f.ddl(t, 10*time.Minute, 250, widenID3749, 2)
			snapshotWidened3749(t, f, 2, 10*time.Minute, map[string][2]string{"id": {"bigint", "bigint"}})
			f.event(t, 11*time.Minute, 300, 2, "3", `{"id":3,"flag":31,"status":"c-between"}`)
			f.ddl(t, 12*time.Minute, 350, widenStatus3749, 3)
			snapshotWidened3749(t, f, 3, 12*time.Minute, map[string][2]string{"id": {"bigint", "bigint"}, "status": {"varchar", "varchar(64)"}})
			long := strings.Repeat("x", 50)
			f.event(t, 15*time.Minute, 400, 1, "5000000000", `{"id":5000000000,"flag":71,"status":"`+long+`"}`)
			f.event(t, 16*time.Minute, 500, 2, "1", `{"id":1,"flag":11,"status":"a-after"}`)
			f.event(t, 17*time.Minute, 600, 3, "4", "")
			reps, failures, err := f.run(t, 30*time.Minute, deltas)
			if err != nil || len(failures) > 0 {
				t.Fatalf("update: err=%v failures=%+v", err, failures)
			}
			if deltas && (len(reps) != 1 || !strings.Contains(reps[0].DeltaCompacted, "id (int to bigint), status (varchar(32) to varchar(64))")) {
				t.Errorf("report: %+v", reps)
			}
			got, _, create := stateOf3749(t, f, 30*time.Minute, "flag")
			if want := []string{"1=11/a-after", "2=21/b-before", "3=31/c-between", "5000000000=71/" + long}; !equalStrings(got, want) {
				t.Errorf("state = %v, want %v", got, want)
			}
			if !strings.Contains(create, "  `id` bigint NOT NULL,\n  `flag` int NOT NULL,\n  `status` varchar(64) DEFAULT 'new',\n  PRIMARY KEY (`id`)\n)") {
				t.Errorf("published CREATE TABLE:\n%s", create)
			}

			f.event(t, 40*time.Minute, 800, 2, "5000000000", `{"id":5000000000,"flag":72,"status":"big2"}`)
			f.event(t, 41*time.Minute, 900, 3, "2", "")
			if _, failures, err = f.run(t, 50*time.Minute, deltas); err != nil || len(failures) > 0 {
				t.Fatalf("second update: err=%v failures=%+v", err, failures)
			}
			got, _, _ = stateOf3749(t, f, 50*time.Minute, "flag")
			if want := []string{"1=11/a-after", "3=31/c-between", "5000000000=72/big2"}; !equalStrings(got, want) {
				t.Errorf("second update: state = %v, want %v", got, want)
			}
		})
	}
}

// The table had no row change in the window, only the MODIFY. With
// carry-forward on, the previous file must not be carried as it is.
func TestFold_widenedColumnNoRowChanged_3749(t *testing.T) {
	testutil.SkipIfNoMySQL(t)
	for _, deltas := range []bool{false, true} {
		t.Run(map[bool]string{false: "deltas_off", true: "deltas_on"}[deltas], func(t *testing.T) {
			f := newFold3749(t, orders3749Create)
			f.ddl(t, 10*time.Minute, 250, widenFlag3749, 2)
			snapshotWidened3749(t, f, 2, 10*time.Minute, flagBigint3749)
			testutil.InsertEvent(t, f.db, "binlog.000001", 400, 500, f.stamp(15*time.Minute), nil,
				"shop", "other", 1, "1", nil, nil, []byte(`{"id":1}`))
			_, failures, err := f.runCfg(t, 30*time.Minute, deltas, true)
			if err != nil || len(failures) > 0 {
				t.Fatalf("update: err=%v failures=%+v", err, failures)
			}
			got, _, create := stateOf3749(t, f, 30*time.Minute, "flag")
			if want := []string{"1=10/a", "2=20/b", "3=30/c", "4=40/d"}; !equalStrings(got, want) {
				t.Errorf("state = %v", got)
			}
			if !strings.Contains(create, "`flag` bigint NOT NULL,") {
				t.Errorf("published CREATE TABLE still has the old type:\n%s", create)
			}
			if typ := columnType3749(t, f, 30*time.Minute, "flag"); typ != "BIGINT" {
				t.Errorf("flag is stored as %s in the new file, want BIGINT", typ)
			}
		})
	}
}

// What is not a widening, or cannot be proven, keeps the refusal, which now
// says why.
func TestFold_widenedColumnStillRefused_3749(t *testing.T) {
	testutil.SkipIfNoMySQL(t)
	modify := func(stmt string, types map[string][2]string, more ...func(t *testing.T, f *fold3520)) func(t *testing.T, f *fold3520) {
		return func(t *testing.T, f *fold3520) {
			f.event(t, 5*time.Minute, 100, 2, "2", `{"id":2,"flag":21,"status":"b-before"}`)
			f.ddl(t, 10*time.Minute, 250, stmt, 2)
			snapshotWidened3749(t, f, 2, 10*time.Minute, types)
			f.event(t, 15*time.Minute, 400, 2, "3", `{"id":3,"flag":31,"status":"c-after"}`)
			for _, m := range more {
				m(t, f)
			}
		}
	}
	nullable := func(col, to string) func(t *testing.T, f *fold3520) {
		return func(t *testing.T, f *fold3520) {
			testutil.MustExec(t, f.db, `UPDATE schema_snapshots SET is_nullable = ? WHERE snapshot_id = 2 AND column_name = ?`, to, col)
		}
	}
	for _, tc := range []struct {
		name string
		seed func(t *testing.T, f *fold3520)
		want string
	}{
		{"a narrower type", modify("ALTER TABLE orders MODIFY flag SMALLINT NOT NULL", map[string][2]string{"flag": {"smallint", "smallint"}}), "smallint does not hold every value of int"},
		{"signed to unsigned", modify("ALTER TABLE orders MODIFY flag BIGINT UNSIGNED NOT NULL", map[string][2]string{"flag": {"bigint", "bigint unsigned"}}), "bigint unsigned does not hold every value of int"},
		{"a shorter VARCHAR", modify("ALTER TABLE orders MODIFY status VARCHAR(8)", map[string][2]string{"status": {"varchar", "varchar(8)"}}), "varchar(8) is shorter than varchar(32)"},
		{"another family of types", modify("ALTER TABLE orders MODIFY flag VARCHAR(20) NOT NULL", map[string][2]string{"flag": {"varchar", "varchar(20)"}}), "a change from int to varchar(20) is not one"},
		{"VARCHAR to TEXT", modify("ALTER TABLE orders MODIFY status TEXT", map[string][2]string{"status": {"text", "text"}}), "a change from varchar(32) to text is not one"},
		{"NULL to NOT NULL", modify("ALTER TABLE orders MODIFY status VARCHAR(64) NOT NULL", map[string][2]string{"status": {"varchar", "varchar(64)"}}, nullable("status", "NO")), "it goes from NULL to NOT NULL"},
		{"a character set in the statement", modify("ALTER TABLE orders MODIFY status VARCHAR(64) CHARACTER SET latin1", map[string][2]string{"status": {"varchar", "varchar(64)"}}), "its definition says CHARACTER"},
		{"the statement moves the column", modify("ALTER TABLE orders MODIFY flag BIGINT NOT NULL FIRST", flagBigint3749), "the statement also moves the column"},
		{"a default that is an expression", modify("ALTER TABLE orders MODIFY flag BIGINT NOT NULL DEFAULT (1+1)", flagBigint3749), "its DEFAULT is (1+1)"},
		{"another statement in the window", modify(widenFlag3749, flagBigint3749, func(t *testing.T, f *fold3520) {
			f.ddl(t, 12*time.Minute, 350, "ALTER TABLE orders ADD INDEX ix (status)", nil)
		}), "does more than modify columns"},
		{"the statement and the snapshot disagree", modify("ALTER TABLE orders MODIFY flag MEDIUMINT NOT NULL", flagBigint3749), "does not hold every value"},
		{"another column changed its type and nothing recorded it", modify(widenFlag3749, flagBigint3749, func(t *testing.T, f *fold3520) {
			snapshotWidened3749(t, f, 3, 20*time.Minute, map[string][2]string{"flag": {"bigint", "bigint"}, "status": {"varchar", "varchar(64)"}})
		}), "with the new definitions, the table still differs from the schema snapshot"},
		{"capture has not passed the statement", func(t *testing.T, f *fold3520) {
			f.event(t, 5*time.Minute, 100, 2, "2", `{"id":2,"flag":21,"status":"b-before"}`)
			f.ddl(t, 10*time.Minute, 900, widenFlag3749, 2)
			snapshotWidened3749(t, f, 2, 10*time.Minute, flagBigint3749)
			f.captureState(t, "mysql", 600, "{}")
		}, "capture has not passed"},
		{"the statement's snapshot still has the old type", func(t *testing.T, f *fold3520) {
			f.event(t, 5*time.Minute, 100, 2, "2", `{"id":2,"flag":21,"status":"b-before"}`)
			f.ddl(t, 10*time.Minute, 250, widenFlag3749, 2)
			f.snapshot(t, 2, 10*time.Minute, true)
			snapshotWidened3749(t, f, 3, 12*time.Minute, flagBigint3749)
			f.event(t, 15*time.Minute, 400, 2, "3", `{"id":3,"flag":31,"status":"c-after"}`)
		}, "does not show the table as that statement left it"},
		{"the statement's snapshot failed", func(t *testing.T, f *fold3520) {
			f.event(t, 5*time.Minute, 100, 2, "2", `{"id":2,"flag":21,"status":"b-before"}`)
			f.ddl(t, 10*time.Minute, 250, widenFlag3749, nil)
			snapshotWidened3749(t, f, 2, 12*time.Minute, flagBigint3749)
			f.event(t, 15*time.Minute, 400, 2, "3", `{"id":3,"flag":31,"status":"c-after"}`)
		}, "capture took no schema snapshot"},
		{"capture dropped changes of the table", modify(widenFlag3749, flagBigint3749, func(t *testing.T, f *fold3520) {
			f.captureState(t, "mysql", 100000, `{"column_count_mismatch":{"count":1,"last_at":"2026-01-01T00:00:00Z","last_file":"binlog.000001","last_pos":300,"tables":["shop.orders"]}}`)
		}), "capture dropped row changes"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFold3749(t, orders3749Create)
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
			if !strings.Contains(msg, tc.want) {
				t.Errorf("refusal does not say %q:\n%s", tc.want, msg)
			}
		})
	}
}

// CHANGE COLUMN under the name the column has is MODIFY (#3749): the update
// publishes the column under its new type.
func TestFold_changeColumnSameName_3749(t *testing.T) {
	testutil.SkipIfNoMySQL(t)
	f := newFold3749(t, orders3749Create)
	f.event(t, 5*time.Minute, 100, 2, "2", `{"id":2,"flag":21,"status":"b-before"}`)
	f.ddl(t, 10*time.Minute, 250, "ALTER TABLE orders CHANGE COLUMN flag flag BIGINT NOT NULL", 2)
	snapshotWidened3749(t, f, 2, 10*time.Minute, flagBigint3749)
	f.event(t, 15*time.Minute, 400, 2, "3", `{"id":3,"flag":5000000000,"status":"c-after"}`)
	if _, failures, err := f.run(t, 30*time.Minute, false); err != nil || len(failures) > 0 {
		t.Fatalf("the update: err=%v failures=%+v", err, failures)
	}
	got, _, create := stateOf3749(t, f, 30*time.Minute, "flag")
	if want := []string{"1=10/a", "2=21/b-before", "3=5000000000/c-after", "4=40/d"}; !equalStrings(got, want) {
		t.Errorf("state = %v, want %v", got, want)
	}
	if !strings.Contains(create, "  `flag` bigint NOT NULL,\n") {
		t.Errorf("published CREATE TABLE:\n%s", create)
	}
}

// With no statement in the window that only modifies columns, a changed type
// is refused as before, in the words it had: the plan says nothing.
func TestFold_noModifyRecordedRefusesAsBefore_3749(t *testing.T) {
	testutil.SkipIfNoMySQL(t)
	for _, stmt := range []string{
		"",
		"ALTER TABLE orders CHANGE COLUMN flag flag2 BIGINT NOT NULL",
		"ALTER TABLE orders MODIFY flag BIGINT NOT NULL, ADD INDEX ix (flag)",
	} {
		t.Run(stmt, func(t *testing.T) {
			f := newFold3749(t, orders3749Create)
			f.event(t, 5*time.Minute, 100, 2, "2", `{"id":2,"flag":21,"status":"b-before"}`)
			if stmt != "" {
				f.ddl(t, 10*time.Minute, 250, stmt, 2)
			}
			snapshotWidened3749(t, f, 2, 10*time.Minute, flagBigint3749)
			f.event(t, 15*time.Minute, 400, 2, "3", `{"id":3,"flag":31,"status":"c-after"}`)
			_, failures, err := f.run(t, 30*time.Minute, true)
			msg := fmt.Sprint(err)
			if err == nil && len(failures) == 1 {
				msg, err = failures[0].Err.Error(), failures[0].Err
			}
			if !errors.Is(err, reconstruct.ErrSchemaChanged) || strings.Contains(msg, "are not written from the copy") || !strings.Contains(msg, "type changed since: flag (int -> bigint)") {
				t.Fatalf("want the refusal of a changed type as it was, got: %s", msg)
			}
		})
	}
}
