//go:build integration

package reconstruct_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/reconstruct"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// addMemo3836 records the ADD of a TEXT column read by capture at +20 min
// (snapshot 2), and one row change after it in the binlog, at pos, dated +15
// min: before the snapshot taken for the statement (#3817).
func addMemo3836(t *testing.T, f *fold3520, pos uint64, after string) {
	t.Helper()
	addColumn3836(t, f, "TEXT", "text", "text", pos, after)
}

// addColumn3836 is addMemo3836 for a column memo of another type.
func addColumn3836(t *testing.T, f *fold3520, def, dataType, columnType string, pos uint64, after string) {
	t.Helper()
	f.ddl(t, 20*time.Minute, 250, "ALTER TABLE orders ADD COLUMN memo "+def+" NULL", 2)
	f.snapshot(t, 2, 20*time.Minute, false)
	var charset any
	if dataType != "blob" {
		charset = "utf8mb4"
	}
	testutil.MustExec(t, f.db, `INSERT INTO schema_snapshots
		(snapshot_id, snapshot_time, schema_name, table_name, column_name, ordinal_position,
		 column_key, data_type, column_type, character_set_name, is_nullable)
		VALUES (2, ?, 'shop', 'orders', 'memo', 3, '', ?, ?, ?, 'YES')`, f.stamp(20*time.Minute), dataType, columnType, charset)
	f.event(t, 15*time.Minute, pos, 2, "3", after)
	testutil.MustExec(t, f.db, "UPDATE binlog_events SET schema_version = 2 WHERE start_pos = ?", pos)
}

func mustUpdate3836(t *testing.T, f *fold3520, at time.Duration, deltas bool) {
	t.Helper()
	if _, failures, err := f.run(t, at, deltas); err != nil || len(failures) > 0 {
		t.Fatalf("the update at %s: err=%v failures=%+v", at, err, failures)
	}
}

// runNamed3836 is the update with shop.orders named as a table to read again.
func runNamed3836(f *fold3520, at time.Duration, deltas bool) ([]*reconstruct.TableReport, []reconstruct.TableFailure, error) {
	return reconstruct.ReconstructTablesDetailed(context.Background(), reconstruct.FullTableConfig{
		IndexDSN: f.dsn, BaselineSrc: f.root, Tables: []string{"shop.orders"},
		At: f.h0.Add(at), OutputDir: f.root, OutputFormat: reconstruct.OutputFormatParquet, TableDeltas: deltas,
		RereadStoredValues: []string{"shop.orders"},
	})
}

// tip3836 is the footer the next update of shop.orders resumes from.
func tip3836(t *testing.T, f *fold3520, at time.Duration) baseline.DumpMetadata {
	t.Helper()
	base, _, _, err := reconstruct.FindBaseline(t.Context(), f.root, "shop", "orders", f.h0.Add(at))
	if err != nil {
		t.Fatal(err)
	}
	if chain, err := baseline.ListTableDelta(t.Context(), base); err == nil && chain != nil && len(chain.Files) > 0 {
		base = chain.Files[len(chain.Files)-1].Upserts
	}
	md, err := baseline.ReadParquetMetadata(base)
	if err != nil {
		t.Fatal(err)
	}
	return md
}

// A copy that an update before #3827 wrote: the table whose added column may
// hold values as the index stores them is updated and said, at every update;
// named by the operator it is refused as a change of its columns (the
// verdict that reads that table again alone). A copy this build wrote clean
// is not asked again (#3836).
func TestUpdate_copyWithStoredValuesOfAnAddedColumn_3836(t *testing.T) {
	testutil.SkipIfNoMySQL(t)
	for _, deltas := range []bool{false, true} {
		name := map[bool]string{false: "deltas_off", true: "deltas_on"}[deltas]

		t.Run(name+"/written_before_the_check", func(t *testing.T) {
			f := newFold3520(t)
			addMemo3836(t, f, 400, `{"id":3,"status":"c-after","memo":"aGVsbG8="}`)
			restore := reconstruct.WithoutAddedValuesStampForTest()
			mustUpdate3836(t, f, 30*time.Minute, deltas)
			restore()
			if tip3836(t, f, 30*time.Minute).AddedValuesChecked {
				t.Fatal("the fixture's update stamped its file")
			}
			f.event(t, 35*time.Minute, 600, 2, "4", `{"id":4,"status":"d-after","memo":null}`)
			testutil.MustExec(t, f.db, "UPDATE binlog_events SET schema_version = 2 WHERE start_pos = 600")
			// Not named: the table is updated, and the report says it. The
			// file is not stamped, so the next update says it again.
			for _, at := range []time.Duration{40 * time.Minute, 41 * time.Minute} {
				reports, failures, err := f.run(t, at, deltas)
				if err != nil || len(failures) > 0 || len(reports) != 1 {
					t.Fatalf("the update at %s: err=%v failures=%+v", at, err, failures)
				}
				for _, want := range []string{"`memo`", "binlog.000001:400", "BINTRAIL_BASELINE_REREAD_STORED_VALUES=shop.orders"} {
					if !strings.Contains(reports[0].StoredValues, want) {
						t.Errorf("at %s the report does not say %q:\n%s", at, want, reports[0].StoredValues)
					}
				}
				outcomes := reconstruct.RefreshOutcomes([]string{"shop.orders"}, reports, nil)
				if len(outcomes) != 1 || outcomes[0].Refused() || !strings.Contains(outcomes[0].Detail, "`memo`") {
					t.Errorf("at %s outcomes = %+v, want the table updated and the finding in its detail", at, outcomes)
				}
				if tip3836(t, f, at).AddedValuesChecked {
					t.Errorf("at %s the file was stamped as checked", at)
				}
			}
			// Named: refused as a change of its columns, the verdict that
			// reads the table again alone. The run's own error repeats it.
			_, failures, _ := runNamed3836(f, 42*time.Minute, deltas)
			if len(failures) != 1 || !errors.Is(failures[0].Err, reconstruct.ErrSchemaChanged) {
				t.Fatalf("failures = %+v, want shop.orders refused as a change of its columns", failures)
			}
			if msg := failures[0].Err.Error(); !strings.Contains(msg, "`memo`") || !strings.Contains(msg, "baseline-reread-stored-values") {
				t.Errorf("the refusal does not name the column and the option:\n%s", msg)
			}
			outcomes := reconstruct.RefreshOutcomes([]string{"shop.orders"}, nil, failures)
			if len(outcomes) != 1 || outcomes[0].Verdict != reconstruct.RefreshVerdictRefusedDDL {
				t.Errorf("outcomes = %+v, want %s", outcomes, reconstruct.RefreshVerdictRefusedDDL)
			}
		})

		t.Run(name+"/written_by_this_build", func(t *testing.T) {
			f := newFold3520(t)
			addMemo3836(t, f, 400, `{"id":3,"status":"c-after","memo":"aGVsbG8="}`)
			mustUpdate3836(t, f, 30*time.Minute, deltas)
			if !tip3836(t, f, 30*time.Minute).AddedValuesChecked {
				t.Fatal("the update did not stamp what it wrote")
			}
			f.event(t, 35*time.Minute, 600, 2, "4", `{"id":4,"status":"d-after","memo":null}`)
			testutil.MustExec(t, f.db, "UPDATE binlog_events SET schema_version = 2 WHERE start_pos = 600")
			mustUpdate3836(t, f, 40*time.Minute, deltas)
			if !tip3836(t, f, 40*time.Minute).AddedValuesChecked {
				t.Error("the second update did not pass the stamp on")
			}
		})

		// The same copy, where the late change holds NULL in the new column:
		// nothing was published as stored.
		t.Run(name+"/null_in_the_added_column", func(t *testing.T) {
			f := newFold3520(t)
			addMemo3836(t, f, 400, `{"id":3,"status":"c-after","memo":null}`)
			defer reconstruct.WithoutAddedValuesStampForTest()()
			mustUpdate3836(t, f, 30*time.Minute, deltas)
			f.event(t, 35*time.Minute, 600, 2, "4", `{"id":4,"status":"d-after","memo":null}`)
			testutil.MustExec(t, f.db, "UPDATE binlog_events SET schema_version = 2 WHERE start_pos = 600")
			mustUpdate3836(t, f, 40*time.Minute, deltas)
		})

		// The late change is in THIS update's window: this build decodes it
		// (#3827), so a file with no stamp before it is no reason to refuse.
		t.Run(name+"/late_change_in_this_window", func(t *testing.T) {
			f := newFold3520(t)
			f.event(t, 5*time.Minute, 100, 2, "1", `{"id":1,"status":"a-after"}`)
			testutil.MustExec(t, f.db, "UPDATE binlog_events SET schema_version = 1 WHERE start_pos = 100")
			restore := reconstruct.WithoutAddedValuesStampForTest()
			mustUpdate3836(t, f, 10*time.Minute, deltas)
			restore()
			addMemo3836(t, f, 400, `{"id":3,"status":"c-after","memo":"aGVsbG8="}`)
			mustUpdate3836(t, f, 30*time.Minute, deltas)
			if !tip3836(t, f, 30*time.Minute).AddedValuesChecked {
				t.Error("the update did not stamp what it wrote")
			}
		})
	}
}

// Every type #3817 names is found, and a type the index stores as it is
// (an INT here) is not.
func TestUpdate_storedValuesByColumnType_3836(t *testing.T) {
	testutil.SkipIfNoMySQL(t)
	for _, c := range []struct {
		name, def, dataType, columnType, value string
		refused                                bool
	}{
		{"blob", "BLOB", "blob", "blob", `"aGVsbG8="`, true},
		{"enum", "ENUM('a','b')", "enum", "enum('a','b')", `2`, true},
		{"set", "SET('a','b')", "set", "set('a','b')", `3`, true},
		{"int", "INT", "int", "int", `7`, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			f := newFold3520(t)
			addColumn3836(t, f, c.def, c.dataType, c.columnType, 400, `{"id":3,"status":"c-after","memo":`+c.value+`}`)
			restore := reconstruct.WithoutAddedValuesStampForTest()
			mustUpdate3836(t, f, 30*time.Minute, true)
			restore()
			f.event(t, 35*time.Minute, 600, 2, "4", `{"id":4,"status":"d-after","memo":null}`)
			testutil.MustExec(t, f.db, "UPDATE binlog_events SET schema_version = 2 WHERE start_pos = 600")
			_, failures, _ := runNamed3836(f, 40*time.Minute, true)
			switch {
			case c.refused && (len(failures) != 1 || !errors.Is(failures[0].Err, reconstruct.ErrSchemaChanged)):
				t.Fatalf("failures=%+v, want the table refused", failures)
			case !c.refused && len(failures) != 0:
				t.Fatalf("failures=%+v, want none", failures)
			}
		})
	}
}

// The walk reads the table's changes in pages and ends at the changes from
// before the statement: a late change beyond one page is still found, and
// one behind a run of changes read with the older snapshot is not looked for.
func TestUpdate_storedValuesWalk_3836(t *testing.T) {
	testutil.SkipIfNoMySQL(t)
	defer reconstruct.ShortStoredValuesWalkForTest(3, 4)()
	defer reconstruct.WithoutAddedValuesStampForTest()()
	seed := func(t *testing.T, older int) *fold3520 {
		f := newFold3520(t)
		// The late change with a value, at +12 min, then older changes read
		// with snapshot 1 at +11 min and 8 late ones with NULL after it.
		addMemo3836(t, f, 400, `{"id":3,"status":"c-after","memo":null}`)
		f.event(t, 12*time.Minute, 300, 2, "2", `{"id":2,"status":"b-after","memo":"aGVsbG8="}`)
		testutil.MustExec(t, f.db, "UPDATE binlog_events SET schema_version = 2, event_timestamp = ? WHERE start_pos = 300", f.stamp(12*time.Minute))
		for i := 0; i < 8; i++ {
			f.event(t, 13*time.Minute, uint64(310+i), 2, "4", `{"id":4,"status":"d","memo":null}`)
		}
		testutil.MustExec(t, f.db, "UPDATE binlog_events SET schema_version = 2 WHERE start_pos BETWEEN 310 AND 317")
		for i := 0; i < older; i++ {
			f.event(t, 12*time.Minute+30*time.Second, uint64(260+i), 2, "1", `{"id":1,"status":"a"}`)
		}
		testutil.MustExec(t, f.db, "UPDATE binlog_events SET schema_version = 1 WHERE start_pos BETWEEN 260 AND 299")
		mustUpdate3836(t, f, 30*time.Minute, true)
		f.event(t, 35*time.Minute, 600, 2, "4", `{"id":4,"status":"d-after","memo":null}`)
		testutil.MustExec(t, f.db, "UPDATE binlog_events SET schema_version = 2 WHERE start_pos = 600")
		return f
	}
	t.Run("found beyond one page", func(t *testing.T) {
		f := seed(t, 0)
		_, failures, _ := runNamed3836(f, 40*time.Minute, true)
		if len(failures) != 1 || !errors.Is(failures[0].Err, reconstruct.ErrSchemaChanged) {
			t.Fatalf("failures=%+v, want the table refused", failures)
		}
	})
	t.Run("ends at the changes from before the statement", func(t *testing.T) {
		f := seed(t, 4)
		if _, failures, err := runNamed3836(f, 40*time.Minute, true); err != nil || len(failures) > 0 {
			t.Fatalf("err=%v failures=%+v, want the table updated", err, failures)
		}
	})
}
