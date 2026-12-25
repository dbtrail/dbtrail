//go:build integration

package reconstruct_test

import (
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/reconstruct"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

const renameFlag3749 = "ALTER TABLE orders RENAME COLUMN flag TO state"

// snapshotRenamed3749 records schema snapshot id with flag under the name
// state: the table as renameFlag3749 left it.
func snapshotRenamed3749(t *testing.T, f *fold3520, id int, at time.Duration, extra ...string) {
	t.Helper()
	f.snapshot(t, id, at, true, extra...)
	testutil.MustExec(t, f.db, `UPDATE schema_snapshots SET column_name = 'state' WHERE snapshot_id = ? AND column_name = 'flag'`, id)
}

// seedRename3749 records, in binlog order: an UPDATE before the rename (flag
// in its image), the rename with its snapshot, an UPDATE and an INSERT after
// it (state), and a DELETE.
func seedRename3749(t *testing.T, f *fold3520) {
	f.event(t, 5*time.Minute, 100, 2, "2", `{"id":2,"flag":21,"status":"b-before"}`)
	f.ddl(t, 10*time.Minute, 250, renameFlag3749, 2)
	snapshotRenamed3749(t, f, 2, 10*time.Minute)
	f.event(t, 15*time.Minute, 400, 2, "3", `{"id":3,"state":31,"status":"c-after"}`)
	f.event(t, 16*time.Minute, 500, 1, "7", `{"id":7,"state":71,"status":"g-after"}`)
	f.event(t, 17*time.Minute, 600, 3, "4", "")
}

// renamed3749 reads the newest copy of shop.orders as "id=state/status", the
// names of its columns, and its CREATE TABLE.
func renamed3749(t *testing.T, f *fold3520, at time.Duration) (rows, columns []string, create string) {
	t.Helper()
	return stateOf3749(t, f, at, "state")
}

// TestFold_renamedColumn_3749 is the rename of #3749 through the real fold:
// an update whose window holds a RENAME COLUMN publishes, with the column
// under its new name in the file and in its CREATE TABLE, and the values of
// the rows the window did not touch, of the rows changed before the
// statement and of the rows changed after it. The update after that one
// publishes as usual. With table deltas on, the table is rewritten from the
// copy and a chain starts again from it.
func TestFold_renamedColumn_3749(t *testing.T) {
	testutil.SkipIfNoMySQL(t)
	for _, deltas := range []bool{false, true} {
		t.Run(map[bool]string{false: "deltas_off", true: "deltas_on"}[deltas], func(t *testing.T) {
			f := newFold3749(t, orders3749Create)
			seedRename3749(t, f)
			reps, failures, err := f.run(t, 30*time.Minute, deltas)
			if err != nil || len(failures) > 0 {
				t.Fatalf("first update: err=%v failures=%+v", err, failures)
			}
			if deltas && (len(reps) != 1 || !strings.Contains(reps[0].DeltaCompacted, "flag to state renamed")) {
				t.Errorf("with deltas on the table must be rewritten for the renamed column; report: %+v", reps)
			}
			got, columns, create := renamed3749(t, f, 30*time.Minute)
			if want := []string{"1=10/a", "2=21/b-before", "3=31/c-after", "7=71/g-after"}; !equalStrings(got, want) {
				t.Errorf("after the rename: state = %v, want %v", got, want)
			}
			if !equalStrings(columns, []string{"id", "state", "status"}) {
				t.Errorf("the copy's columns = %v", columns)
			}
			if strings.Contains(create, "flag") || !strings.HasPrefix(create, "/*!40101 SET NAMES binary*/;\nCREATE TABLE `orders` (\n") ||
				!strings.Contains(create, "  `id` int NOT NULL,\n  `state` int NOT NULL,\n  `status` varchar(32) DEFAULT NULL,\n  PRIMARY KEY (`id`)\n)") {
				t.Errorf("published CREATE TABLE:\n%s", create)
			}

			f.event(t, 40*time.Minute, 800, 2, "1", `{"id":1,"state":12,"status":"a2"}`)
			reps, failures, err = f.run(t, 50*time.Minute, deltas)
			if err != nil || len(failures) > 0 {
				t.Fatalf("second update: err=%v failures=%+v", err, failures)
			}
			if deltas && (len(reps) != 1 || !reps[0].TableDelta || reps[0].DeltaCompacted != "") {
				t.Errorf("the second update must extend the new chain, not rewrite: %+v", reps)
			}
			got, columns, _ = renamed3749(t, f, 50*time.Minute)
			if want := []string{"1=12/a2", "2=21/b-before", "3=31/c-after", "7=71/g-after"}; !equalStrings(got, want) || !equalStrings(columns, []string{"id", "state", "status"}) {
				t.Errorf("second update: state = %v, columns %v", got, columns)
			}
		})
	}
}

// The table had no row change in the window, only the rename. With
// carry-forward on, the previous file must not be carried as it is.
func TestFold_renamedColumnNoRowChanged_3749(t *testing.T) {
	testutil.SkipIfNoMySQL(t)
	for _, deltas := range []bool{false, true} {
		t.Run(map[bool]string{false: "deltas_off", true: "deltas_on"}[deltas], func(t *testing.T) {
			f := newFold3749(t, orders3749Create)
			f.ddl(t, 10*time.Minute, 250, renameFlag3749, 2)
			snapshotRenamed3749(t, f, 2, 10*time.Minute)
			testutil.InsertEvent(t, f.db, "binlog.000001", 400, 500, f.stamp(15*time.Minute), nil,
				"shop", "other", 1, "1", nil, nil, []byte(`{"id":1}`))
			_, failures, err := f.runCfg(t, 30*time.Minute, deltas, true)
			if err != nil || len(failures) > 0 {
				t.Fatalf("update: err=%v failures=%+v", err, failures)
			}
			got, columns, create := renamed3749(t, f, 30*time.Minute)
			if want := []string{"1=10/a", "2=20/b", "3=30/c", "4=40/d"}; !equalStrings(got, want) || !equalStrings(columns, []string{"id", "state", "status"}) {
				t.Errorf("state = %v, columns %v", got, columns)
			}
			if strings.Contains(create, "flag") {
				t.Errorf("published CREATE TABLE still has flag:\n%s", create)
			}
		})
	}
}

// A key named the renamed column: the copy takes the definition capture
// recorded after the statement (#3757), which has the key as the server
// left it.
func TestFold_renamedColumnOfAKey_3749(t *testing.T) {
	testutil.SkipIfNoMySQL(t)
	const after = "CREATE TABLE `orders` (\n" +
		"  `id` int NOT NULL,\n" +
		"  `state` int NOT NULL,\n" +
		"  `status` varchar(32) DEFAULT NULL,\n" +
		"  PRIMARY KEY (`id`),\n" +
		"  KEY `ix_flag` (`state`,`status`),\n" +
		"  KEY `ix_only` (`state`)\n" +
		") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4"
	for _, deltas := range []bool{false, true} {
		t.Run(map[bool]string{false: "deltas_off", true: "deltas_on"}[deltas], func(t *testing.T) {
			f := newFold3749(t, orders3749Keyed)
			seedRename3749(t, f)
			testutil.MustExec(t, f.db, `UPDATE schema_changes SET table_definition = ?, definition_read_file = 'binlog.000001', definition_read_pos = 260
				WHERE ddl_query = ?`, after, renameFlag3749)
			_, failures, err := f.run(t, 30*time.Minute, deltas)
			if err != nil || len(failures) > 0 {
				t.Fatalf("update: err=%v failures=%+v", err, failures)
			}
			got, columns, create := renamed3749(t, f, 30*time.Minute)
			if want := []string{"1=10/a", "2=21/b-before", "3=31/c-after", "7=71/g-after"}; !equalStrings(got, want) || !equalStrings(columns, []string{"id", "state", "status"}) {
				t.Errorf("state = %v, columns %v", got, columns)
			}
			if !strings.Contains(create, "KEY `ix_flag` (`state`,`status`),\n") || !strings.Contains(create, "KEY `ix_only` (`state`)\n") || strings.Contains(create, "`flag`") {
				t.Errorf("published CREATE TABLE is not the recorded one:\n%s", create)
			}
		})
	}
}

// What cannot be proven keeps the refusal, which still names the column and
// now says why.
func TestFold_renamedColumnStillRefused_3749(t *testing.T) {
	testutil.SkipIfNoMySQL(t)
	for _, tc := range []struct {
		name   string
		create string
		seed   func(t *testing.T, f *fold3520)
		want   string
	}{
		{"a key names it and no definition is recorded", orders3749Keyed, seedRename3749, "that this update can use: capture recorded no definition with the newest schema change"},
		{"a unique key has it", strings.Replace(orders3749Keyed, "  KEY `ix_only`", "  UNIQUE KEY `ix_only`", 1), seedRename3749, "flag is part of a unique key"},
		{"the primary key has it", strings.Replace(orders3749Create, "PRIMARY KEY (`id`)", "PRIMARY KEY (`id`,`flag`)", 1), seedRename3749, "flag is part of the primary key"},
		{"another column changed its type and nothing recorded it", orders3749Create, func(t *testing.T, f *fold3520) {
			seedRename3749(t, f)
			snapshotRenamed3749(t, f, 3, 20*time.Minute)
			testutil.MustExec(t, f.db, `UPDATE schema_snapshots SET column_type = 'varchar(64)' WHERE snapshot_id = 3 AND column_name = 'status'`)
		}, "with the new names, the table still differs from the schema snapshot"},
		{"the column is a text column", orders3749Create, func(t *testing.T, f *fold3520) {
			seedRename3749(t, f)
			testutil.MustExec(t, f.db, `UPDATE schema_snapshots SET data_type = 'text', column_type = 'text' WHERE column_name IN ('flag', 'state')`)
		}, "state is a TEXT column"},
		{"the statement does more", orders3749Create, func(t *testing.T, f *fold3520) {
			f.event(t, 5*time.Minute, 100, 2, "2", `{"id":2,"flag":21,"status":"b-before"}`)
			f.ddl(t, 10*time.Minute, 250, renameFlag3749, 2)
			f.ddl(t, 11*time.Minute, 300, "ALTER TABLE orders RENAME COLUMN status TO st, ADD INDEX ix (st)", 2)
			snapshotRenamed3749(t, f, 2, 10*time.Minute)
			f.event(t, 15*time.Minute, 400, 2, "3", `{"id":3,"state":31,"status":"c-after"}`)
		}, "does more than rename columns"},
		{"another statement in the window", orders3749Create, func(t *testing.T, f *fold3520) {
			seedRename3749(t, f)
			f.ddl(t, 12*time.Minute, 350, "ALTER TABLE orders ADD INDEX ix (status)", nil)
		}, "does more than rename columns"},
		{"the name comes back in the window", orders3749Create, func(t *testing.T, f *fold3520) {
			seedRename3749(t, f)
			f.ddl(t, 12*time.Minute, 350, "ALTER TABLE orders RENAME COLUMN status TO flag", 2)
		}, "the name flag is used by more than one rename in the window"},
		{"capture has not passed the rename", orders3749Create, func(t *testing.T, f *fold3520) {
			f.event(t, 5*time.Minute, 100, 2, "2", `{"id":2,"flag":21,"status":"b-before"}`)
			f.ddl(t, 10*time.Minute, 900, renameFlag3749, 2)
			snapshotRenamed3749(t, f, 2, 10*time.Minute)
			f.captureState(t, "mysql", 600, "{}")
		}, "capture has not passed"},
		{"the rename's snapshot still has the old name", orders3749Create, func(t *testing.T, f *fold3520) {
			f.event(t, 5*time.Minute, 100, 2, "2", `{"id":2,"flag":21,"status":"b-before"}`)
			f.ddl(t, 10*time.Minute, 250, renameFlag3749, 2)
			f.snapshot(t, 2, 10*time.Minute, true)
			snapshotRenamed3749(t, f, 3, 12*time.Minute)
			f.event(t, 15*time.Minute, 400, 2, "3", `{"id":3,"state":31,"status":"c-after"}`)
		}, "does not show the table as that statement left it"},
		{"the rename's snapshot failed", orders3749Create, func(t *testing.T, f *fold3520) {
			f.event(t, 5*time.Minute, 100, 2, "2", `{"id":2,"flag":21,"status":"b-before"}`)
			f.ddl(t, 10*time.Minute, 250, renameFlag3749, nil)
			snapshotRenamed3749(t, f, 2, 12*time.Minute)
			f.event(t, 15*time.Minute, 400, 2, "3", `{"id":3,"state":31,"status":"c-after"}`)
		}, "capture took no schema snapshot"},
		{"capture dropped changes of the table", orders3749Create, func(t *testing.T, f *fold3520) {
			seedRename3749(t, f)
			f.captureState(t, "mysql", 100000, `{"column_count_mismatch":{"count":1,"last_at":"2026-01-01T00:00:00Z","last_file":"binlog.000001","last_pos":300,"tables":["shop.orders"]}}`)
		}, "capture dropped row changes"},
		{"capture has not saved its position past the update", orders3749Create, func(t *testing.T, f *fold3520) {
			seedRename3749(t, f)
			f.captureState(t, "mysql", 300, "{}")
		}, "capture has saved its position up to"},
		{"a MariaDB source", orders3749Create, func(t *testing.T, f *fold3520) {
			seedRename3749(t, f)
			f.captureState(t, "mariadb", 100000, "{}")
		}, "MariaDB"},
		{"a row changed after the rename still has the old name", orders3749Create, func(t *testing.T, f *fold3520) {
			seedRename3749(t, f)
			f.event(t, 18*time.Minute, 700, 2, "1", `{"id":1,"flag":11,"state":11,"status":"a-both"}`)
		}, "a row has both flag and state"},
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

// With no rename recorded, a column gone and another one new is refused as
// before, in the words it had: the rename plan says nothing.
func TestFold_noRenameRecordedRefusesAsBefore_3749(t *testing.T) {
	testutil.SkipIfNoMySQL(t)
	f := newFold3749(t, orders3749Create)
	f.event(t, 5*time.Minute, 100, 2, "2", `{"id":2,"flag":21,"status":"b-before"}`)
	snapshotRenamed3749(t, f, 2, 10*time.Minute)
	f.event(t, 15*time.Minute, 400, 2, "3", `{"id":3,"state":31,"status":"c-after"}`)
	_, failures, err := f.run(t, 30*time.Minute, true)
	msg := fmt.Sprint(err)
	if err == nil && len(failures) == 1 {
		msg, err = failures[0].Err.Error(), failures[0].Err
	}
	if !errors.Is(err, reconstruct.ErrSchemaChanged) || strings.Contains(msg, "renamed") || !strings.Contains(msg, "a column is also gone") {
		t.Fatalf("want the refusal of an added column beside a gone one, got: %s", msg)
	}
}

// The table already has a delta chain with rows in it when the column is
// renamed: the rewrite starts from the base and the chain, whose files have
// the old name.
func TestFold_renamedColumnOverAChain_3749(t *testing.T) {
	testutil.SkipIfNoMySQL(t)
	f := newFold3749(t, orders3749Create)
	f.event(t, 2*time.Minute, 100, 2, "1", `{"id":1,"flag":11,"status":"a1"}`)
	f.event(t, 3*time.Minute, 200, 3, "4", "")
	reps, failures, err := f.run(t, 5*time.Minute, true)
	if err != nil || len(failures) > 0 || len(reps) != 1 || !reps[0].TableDelta {
		t.Fatalf("the update before the rename must write a delta pair: err=%v failures=%+v reps=%+v", err, failures, reps)
	}
	f.event(t, 8*time.Minute, 350, 2, "2", `{"id":2,"flag":21,"status":"b-before"}`)
	f.ddl(t, 10*time.Minute, 500, renameFlag3749, 2)
	snapshotRenamed3749(t, f, 2, 10*time.Minute)
	f.event(t, 15*time.Minute, 650, 2, "3", `{"id":3,"state":31,"status":"c-after"}`)
	reps, failures, err = f.run(t, 30*time.Minute, true)
	if err != nil || len(failures) > 0 {
		t.Fatalf("the update with the rename: err=%v failures=%+v", err, failures)
	}
	if len(reps) != 1 || !strings.Contains(reps[0].DeltaCompacted, "flag to state renamed") {
		t.Errorf("the table must be rewritten for the renamed column; report: %+v", reps)
	}
	got, columns, create := renamed3749(t, f, 30*time.Minute)
	if want := []string{"1=11/a1", "2=21/b-before", "3=31/c-after"}; !equalStrings(got, want) || !equalStrings(columns, []string{"id", "state", "status"}) {
		t.Errorf("state = %v, columns %v", got, columns)
	}
	if strings.Contains(create, "flag") {
		t.Errorf("published CREATE TABLE still has flag:\n%s", create)
	}
}

// Two columns renamed in one window, by two statements and by one: each
// statement's schema snapshot must show the table as that statement left it.
func TestFold_twoRenamedColumns_3749(t *testing.T) {
	testutil.SkipIfNoMySQL(t)
	const renameExtra = "ALTER TABLE orders RENAME COLUMN extra TO more, ALGORITHM=INSTANT"
	two := func(firstSnapshotHasExtra bool) func(t *testing.T, f *fold3520) {
		return func(t *testing.T, f *fold3520) {
			f.event(t, 5*time.Minute, 100, 2, "1", `{"id":1,"flag":11,"status":"a1","extra":1}`)
			f.ddl(t, 10*time.Minute, 250, renameFlag3749, 2)
			if firstSnapshotHasExtra {
				snapshotRenamed3749(t, f, 2, 10*time.Minute, "extra")
			} else {
				snapshotRenamed3749(t, f, 2, 10*time.Minute, "more")
			}
			f.event(t, 12*time.Minute, 300, 2, "2", `{"id":2,"state":22,"status":"b-mid","extra":5}`)
			f.ddl(t, 13*time.Minute, 450, renameExtra, 3)
			snapshotRenamed3749(t, f, 3, 13*time.Minute, "more")
			f.event(t, 15*time.Minute, 600, 2, "3", `{"id":3,"state":33,"status":"c-after","more":7}`)
		}
	}
	for _, tc := range []struct {
		name string
		seed func(t *testing.T, f *fold3520)
		want string // a refusal, or "" to publish
	}{
		{"two statements", two(true), ""},
		{"one statement", func(t *testing.T, f *fold3520) {
			f.event(t, 5*time.Minute, 100, 2, "1", `{"id":1,"flag":11,"status":"a1","extra":1}`)
			f.ddl(t, 10*time.Minute, 250, "ALTER TABLE orders RENAME COLUMN flag TO state, RENAME COLUMN extra TO more", 2)
			snapshotRenamed3749(t, f, 2, 10*time.Minute, "more")
			f.event(t, 12*time.Minute, 300, 2, "2", `{"id":2,"state":22,"status":"b-mid","more":5}`)
			f.event(t, 15*time.Minute, 600, 2, "3", `{"id":3,"state":33,"status":"c-after","more":7}`)
		}, ""},
		{"capture read the first statement after the second ran", two(false), "does not show the table as that statement left it"},
	} {
		for _, deltas := range []bool{false, true} {
			// No "=" in the name: see TestFold_twoDroppedColumns_3749.
			t.Run(tc.name+map[bool]string{false: ", deltas off", true: ", deltas on"}[deltas], func(t *testing.T) {
				f := newFold3749(t, orders3749Two, "extra")
				tc.seed(t, f)
				_, failures, err := f.run(t, 30*time.Minute, deltas)
				if tc.want != "" {
					msg := fmt.Sprint(err)
					if err == nil && len(failures) == 1 {
						msg, err = failures[0].Err.Error(), failures[0].Err
					}
					if !errors.Is(err, reconstruct.ErrSchemaChanged) || !strings.Contains(msg, tc.want) {
						t.Fatalf("want a refusal saying %q, got: %s", tc.want, msg)
					}
					return
				}
				if err != nil || len(failures) > 0 {
					t.Fatalf("update: err=%v failures=%+v", err, failures)
				}
				got, columns, create := stateOf3749(t, f, 30*time.Minute, "state", "more")
				if want := []string{"1=11/1/a1", "2=22/5/b-mid", "3=33/7/c-after", "4=40/9/d"}; !equalStrings(got, want) || !equalStrings(columns, []string{"id", "more", "state", "status"}) {
					t.Errorf("state = %v, columns %v", got, columns)
				}
				if strings.Contains(create, "flag") || strings.Contains(create, "extra") {
					t.Errorf("published CREATE TABLE:\n%s", create)
				}
			})
		}
	}
}
