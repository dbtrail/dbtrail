//go:build integration

package reconstruct_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/indexer"
	"github.com/dbtrail/dbtrail/internal/reconstruct"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// The backup of shop.orders (id, status) the fold starts from (#3520).
const orders3520Create = "CREATE TABLE `orders` (\n" +
	"  `id` int NOT NULL,\n" +
	"  `status` varchar(32) DEFAULT NULL,\n" +
	"  PRIMARY KEY (`id`)\n" +
	") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;\n"

type fold3520 struct {
	db    *sql.DB
	dsn   string
	root  string
	h0    time.Time
	stamp func(time.Duration) string
}

// newFold3520 seeds an index and a backup at h0 anchored at binlog.000001:4,
// holding ids 1-4, and the schema snapshot before the ADD.
func newFold3520(t *testing.T) *fold3520 {
	t.Helper()
	ctx := context.Background()
	db, dbName := testutil.CreateTestDB(t)
	if err := indexer.CreateIndexTables(ctx, db, 48, false, nil); err != nil {
		t.Fatalf("CreateIndexTables: %v", err)
	}
	if err := indexer.EnsureSchema(db); err != nil {
		t.Fatalf("EnsureSchema: %v", err)
	}
	// An hour ahead: CreateIndexTables lays its partitions forward.
	h0 := time.Now().UTC().Truncate(time.Hour).Add(time.Hour)
	f := &fold3520{db: db, dsn: testutil.BaseDSN() + "/" + dbName, root: t.TempDir(), h0: h0,
		stamp: func(d time.Duration) string { return h0.Add(d).Format("2006-01-02 15:04:05") }}
	f.snapshot(t, 1, -time.Hour, false)
	f.captureState(t, "mysql", 100000, "{}")

	snapDir := filepath.Join(f.root, strings.ReplaceAll(h0.Format(time.RFC3339), ":", "-"))
	cols, err := baseline.ParseSchemaText(orders3520Create)
	if err != nil {
		t.Fatalf("ParseSchemaText: %v", err)
	}
	w, err := baseline.NewWriter(filepath.Join(snapDir, "shop", "orders.parquet"), cols, baseline.WriterConfig{
		Compression: "none", RowGroupSize: 100,
		Metadata: map[string]string{
			baseline.MetaKeyCreateTableSQL:    orders3520Create,
			baseline.MetaKeyBinlogFile:        "binlog.000001",
			baseline.MetaKeyBinlogPos:         "4",
			baseline.MetaKeySnapshotTimestamp: h0.Format(time.RFC3339),
		},
	})
	if err != nil {
		t.Fatalf("baseline.NewWriter: %v", err)
	}
	for _, r := range [][]string{{"1", "a"}, {"2", "b"}, {"3", "c"}, {"4", "d"}} {
		if err := w.WriteRow(r, []bool{false, false}); err != nil {
			t.Fatalf("WriteRow: %v", err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	if err := baseline.WriteSuccessMarker(snapDir); err != nil {
		t.Fatalf("WriteSuccessMarker: %v", err)
	}
	return f
}

// captureState writes stream_state as a MySQL capture leaves it: its flavor,
// its saved position in binlog.000001, and its ledger of dropped changes.
func (f *fold3520) captureState(t *testing.T, flavor string, pos uint64, skips string) {
	t.Helper()
	testutil.MustExec(t, f.db, `INSERT INTO stream_state (id, mode, binlog_file, binlog_position, flavor, server_id, last_checkpoint, capture_skips)
		VALUES (1, 'position', 'binlog.000001', ?, ?, 1, UTC_TIMESTAMP(), ?)
		ON DUPLICATE KEY UPDATE binlog_position = VALUES(binlog_position), flavor = VALUES(flavor), capture_skips = VALUES(capture_skips)`,
		pos, flavor, skips)
}

// snapshot records schema snapshot id at h0+at: (id, status), or (id, flag,
// status) once flag was added after id.
// extra columns, nullable ints, come last.
func (f *fold3520) snapshot(t *testing.T, id int, at time.Duration, withFlag bool, extra ...string) {
	t.Helper()
	type col struct{ name, key, dataType, columnType, nullable, charset string }
	cols := []col{{"id", "PRI", "int", "int", "NO", ""}}
	if withFlag {
		cols = append(cols, col{"flag", "", "int", "int", "NO", ""})
	}
	cols = append(cols, col{"status", "", "varchar", "varchar(32)", "YES", "utf8mb4"})
	for _, e := range extra {
		cols = append(cols, col{e, "", "int", "int", "YES", ""})
	}
	for i, c := range cols {
		var cs any
		if c.charset != "" {
			cs = c.charset
		}
		testutil.MustExec(t, f.db, `INSERT INTO schema_snapshots
			(snapshot_id, snapshot_time, schema_name, table_name, column_name, ordinal_position,
			 column_key, data_type, column_type, character_set_name, is_nullable)
			VALUES (?, ?, 'shop', 'orders', ?, ?, ?, ?, ?, ?, ?)`,
			id, f.stamp(at), c.name, i+1, c.key, c.dataType, c.columnType, cs, c.nullable)
	}
}

func (f *fold3520) ddl(t *testing.T, at time.Duration, pos uint64, query string, snapshotID any) {
	t.Helper()
	testutil.MustExec(t, f.db, `INSERT INTO schema_changes
		(detected_at, binlog_file, binlog_pos, schema_name, table_name, ddl_type, ddl_query, snapshot_id)
		VALUES (?, 'binlog.000001', ?, 'shop', 'orders', 'ALTER TABLE', ?, ?)`,
		f.stamp(at), pos, query, snapshotID)
}

func (f *fold3520) event(t *testing.T, at time.Duration, start uint64, evType uint8, pk, after string) {
	t.Helper()
	var afterJSON []byte
	if after != "" {
		afterJSON = []byte(after)
	}
	testutil.InsertEvent(t, f.db, "binlog.000001", start, start+100, f.stamp(at), nil,
		"shop", "orders", evType, pk, nil, nil, afterJSON)
}

func (f *fold3520) run(t *testing.T, at time.Duration, deltas bool) ([]*reconstruct.TableReport, []reconstruct.TableFailure, error) {
	t.Helper()
	return f.runCfg(t, at, deltas, false)
}

func (f *fold3520) runCfg(t *testing.T, at time.Duration, deltas, carry bool) ([]*reconstruct.TableReport, []reconstruct.TableFailure, error) {
	t.Helper()
	return reconstruct.ReconstructTablesDetailed(context.Background(), reconstruct.FullTableConfig{
		IndexDSN: f.dsn, BaselineSrc: f.root, Tables: []string{"shop.orders"},
		At: f.h0.Add(at), OutputDir: f.root, OutputFormat: reconstruct.OutputFormatParquet, TableDeltas: deltas,
		CarryForwardUnchanged: carry,
	})
}

// state reads the newest copy of shop.orders as "id=flag/status", through the
// table delta state when a chain is beside it, and its CREATE TABLE.
func (f *fold3520) state(t *testing.T, at time.Duration) ([]string, string) {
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
	rows, err := ddb.Query("SELECT id, flag, status FROM " + src)
	if err != nil {
		t.Fatalf("read %s: %v", base, err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var id int32
		var flag sql.NullInt32
		var status sql.NullString
		if err := rows.Scan(&id, &flag, &status); err != nil {
			t.Fatalf("scan: %v", err)
		}
		fl := "NULL"
		if flag.Valid {
			fl = fmt.Sprint(flag.Int32)
		}
		out = append(out, fmt.Sprintf("%d=%s/%s", id, fl, status.String))
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterate: %v", err)
	}
	sort.Strings(out)
	return out, md.CreateTableSQL
}

const addFlag3520 = "ALTER TABLE orders ADD COLUMN flag INT NOT NULL DEFAULT 5 AFTER id"

// seedWindow3520 records, in binlog order: an UPDATE before the ADD (no flag
// in its image), the ADD with its snapshot, an UPDATE and an INSERT after it
// (flag in their images), and a DELETE.
func seedWindow3520(t *testing.T, f *fold3520) {
	f.event(t, 5*time.Minute, 100, 2, "2", `{"id":2,"status":"b-before"}`)
	f.ddl(t, 10*time.Minute, 250, addFlag3520, 2)
	f.snapshot(t, 2, 10*time.Minute, true)
	f.event(t, 15*time.Minute, 400, 2, "3", `{"id":3,"flag":9,"status":"c-after"}`)
	f.event(t, 16*time.Minute, 500, 1, "7", `{"id":7,"flag":11,"status":"g-after"}`)
	f.event(t, 17*time.Minute, 600, 3, "4", "")
}

// TestFold_addedColumnFilledIn_3520 is #3520 through the real fold: an update
// whose window holds an ADD COLUMN publishes, with the column in the order
// the ADD put it, its default for the rows that existed then, and the row
// images' values for the rows changed after it. The update after that one
// publishes as usual. With table deltas on, the table is rewritten from the
// copy and a chain starts again from it.
func TestFold_addedColumnFilledIn_3520(t *testing.T) {
	testutil.SkipIfNoMySQL(t)
	for _, deltas := range []bool{false, true} {
		t.Run(map[bool]string{false: "deltas_off", true: "deltas_on"}[deltas], func(t *testing.T) {
			f := newFold3520(t)
			seedWindow3520(t, f)
			reps, failures, err := f.run(t, 30*time.Minute, deltas)
			if err != nil || len(failures) > 0 {
				t.Fatalf("first update: err=%v failures=%+v", err, failures)
			}
			if deltas && (len(reps) != 1 || !strings.Contains(reps[0].DeltaCompacted, "flag added")) {
				t.Errorf("with deltas on the table must be rewritten for the added column; report: %+v", reps)
			}
			got, create := f.state(t, 30*time.Minute)
			want := []string{"1=5/a", "2=5/b-before", "3=9/c-after", "7=11/g-after"}
			if !equalStrings(got, want) {
				t.Errorf("after the ADD: state = %v, want %v", got, want)
			}
			cols, err := baseline.ParseSchemaText(create)
			if err != nil {
				t.Fatalf("published CREATE TABLE: %v", err)
			}
			var names []string
			for _, c := range cols {
				names = append(names, c.Name)
			}
			if !equalStrings(names, []string{"id", "flag", "status"}) || !strings.Contains(create, "`flag` int NOT NULL DEFAULT '5'") {
				t.Errorf("published CREATE TABLE:\n%s", create)
			}

			// The next update: nothing to fill in, and it publishes as usual.
			f.event(t, 40*time.Minute, 800, 2, "1", `{"id":1,"flag":6,"status":"a2"}`)
			reps, failures, err = f.run(t, 50*time.Minute, deltas)
			if err != nil || len(failures) > 0 {
				t.Fatalf("second update: err=%v failures=%+v", err, failures)
			}
			if deltas && (len(reps) != 1 || !reps[0].TableDelta || reps[0].DeltaCompacted != "") {
				t.Errorf("the second update must extend the new chain, not rewrite: %+v", reps)
			}
			got, _ = f.state(t, 50*time.Minute)
			want = []string{"1=6/a2", "2=5/b-before", "3=9/c-after", "7=11/g-after"}
			if !equalStrings(got, want) {
				t.Errorf("second update: state = %v, want %v", got, want)
			}
		})
	}
}

// TestFold_addedColumnNoRowChanged_3520: the table had no row change in the
// window, only the ADD (changes on another table move the cut past it). With
// carry-forward on, the previous file must not be carried as it is: it lacks
// the column and its CREATE TABLE is the old one. Every row gets the default.
func TestFold_addedColumnNoRowChanged_3520(t *testing.T) {
	testutil.SkipIfNoMySQL(t)
	for _, deltas := range []bool{false, true} {
		t.Run(map[bool]string{false: "deltas_off", true: "deltas_on"}[deltas], func(t *testing.T) {
			f := newFold3520(t)
			f.ddl(t, 10*time.Minute, 250, addFlag3520, 2)
			f.snapshot(t, 2, 10*time.Minute, true)
			testutil.InsertEvent(t, f.db, "binlog.000001", 400, 500, f.stamp(15*time.Minute), nil,
				"shop", "other", 1, "1", nil, nil, []byte(`{"id":1}`))
			_, failures, err := f.runCfg(t, 30*time.Minute, deltas, true)
			if err != nil || len(failures) > 0 {
				t.Fatalf("update: err=%v failures=%+v", err, failures)
			}
			got, create := f.state(t, 30*time.Minute)
			want := []string{"1=5/a", "2=5/b", "3=5/c", "4=5/d"}
			if !equalStrings(got, want) {
				t.Errorf("state = %v, want %v", got, want)
			}
			if !strings.Contains(create, "`flag` int NOT NULL DEFAULT '5'") {
				t.Errorf("published CREATE TABLE lacks flag:\n%s", create)
			}
		})
	}
}

// TestFold_addedColumnDropsElsewhere_3520: the capture's ledger refuses only
// for a drop that may be of this table after the backup. A drop of another
// table, or of this one before the backup, leaves the fill alone.
func TestFold_addedColumnDropsElsewhere_3520(t *testing.T) {
	testutil.SkipIfNoMySQL(t)
	for _, tc := range []struct{ name, skips string }{
		{"another table", `{"column_count_mismatch":{"count":3,"last_at":"2026-01-01T00:00:00Z","last_file":"binlog.000001","last_pos":300,"tables":["shop.other"]}}`},
		{"this table, before the backup by position", `{"column_count_mismatch":{"count":1,"last_at":"2026-01-01T00:00:00Z","last_file":"binlog.000001","last_pos":4,"tables":["shop.orders"]}}`},
		{"this table, long before the backup by time", `{"table_not_in_snapshot":{"count":1,"last_at":"2020-01-01T00:00:00Z","tables":["shop.orders"]}}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFold3520(t)
			seedWindow3520(t, f)
			f.captureState(t, "mysql", 100000, tc.skips)
			_, failures, err := f.run(t, 30*time.Minute, false)
			if err != nil || len(failures) > 0 {
				t.Fatalf("update: err=%v failures=%+v", err, failures)
			}
			got, _ := f.state(t, 30*time.Minute)
			if want := []string{"1=5/a", "2=5/b-before", "3=9/c-after", "7=11/g-after"}; !equalStrings(got, want) {
				t.Errorf("state = %v, want %v", got, want)
			}
		})
	}
}

// TestFold_addedColumnStillRefused_3520: what cannot be proven keeps the
// refusal, which still names the column and now says why.
func TestFold_addedColumnStillRefused_3520(t *testing.T) {
	testutil.SkipIfNoMySQL(t)
	for _, tc := range []struct {
		name string
		seed func(t *testing.T, f *fold3520)
		want string
	}{
		{"default changed after the ADD", func(t *testing.T, f *fold3520) {
			seedWindow3520(t, f)
			f.ddl(t, 12*time.Minute, 350, "ALTER TABLE orders ALTER COLUMN flag SET DEFAULT 7", nil)
		}, "does more than add columns"},
		{"capture has not passed the ADD", func(t *testing.T, f *fold3520) {
			f.event(t, 5*time.Minute, 100, 2, "2", `{"id":2,"status":"b-before"}`)
			f.ddl(t, 10*time.Minute, 900, addFlag3520, 2)
			f.snapshot(t, 2, 10*time.Minute, true)
			f.captureState(t, "mysql", 600, "{}")
		}, "capture has not passed"},
		{"an expression default", func(t *testing.T, f *fold3520) {
			f.event(t, 5*time.Minute, 100, 2, "2", `{"id":2,"status":"b-before"}`)
			f.ddl(t, 10*time.Minute, 250, "ALTER TABLE orders ADD COLUMN flag INT NOT NULL DEFAULT (id + 1) AFTER id", 2)
			f.snapshot(t, 2, 10*time.Minute, true)
			f.event(t, 15*time.Minute, 400, 2, "3", `{"id":3,"flag":9,"status":"c-after"}`)
		}, "expression"},
		{"no record of the ADD", func(t *testing.T, f *fold3520) {
			f.event(t, 5*time.Minute, 100, 2, "2", `{"id":2,"status":"b-before"}`)
			f.snapshot(t, 2, 10*time.Minute, true)
			f.event(t, 15*time.Minute, 400, 2, "3", `{"id":3,"flag":9,"status":"c-after"}`)
		}, "no ALTER TABLE recorded inside the window adds flag"},
		// Capture read the ADD late: the snapshot it took then already had
		// the column of a later ALTER (#3520 review).
		{"the ADD's snapshot has a later ALTER's column", func(t *testing.T, f *fold3520) {
			f.event(t, 5*time.Minute, 100, 2, "2", `{"id":2,"status":"b-before"}`)
			f.ddl(t, 10*time.Minute, 250, addFlag3520, 2)
			f.snapshot(t, 2, 10*time.Minute, true, "c2")
			f.ddl(t, 12*time.Minute, 350, "ALTER TABLE orders ADD COLUMN c2 INT NULL", 3)
			f.snapshot(t, 3, 12*time.Minute, true, "c2")
			f.event(t, 15*time.Minute, 400, 2, "3", `{"id":3,"flag":9,"status":"c-after","c2":null}`)
		}, "does not show the table as that statement left it"},
		{"a replay of the ADD took a snapshot with a later column", func(t *testing.T, f *fold3520) {
			seedWindow3520(t, f)
			f.ddl(t, 10*time.Minute, 250, addFlag3520, 3)
			f.snapshot(t, 3, 11*time.Minute, true, "c2")
			f.snapshot(t, 4, 20*time.Minute, true)
		}, "does not show the table as that statement left it"},
		{"the ADD left no snapshot", func(t *testing.T, f *fold3520) {
			f.event(t, 5*time.Minute, 100, 2, "2", `{"id":2,"status":"b-before"}`)
			f.ddl(t, 10*time.Minute, 250, addFlag3520, nil)
			f.snapshot(t, 2, 10*time.Minute, true)
			f.event(t, 15*time.Minute, 400, 2, "3", `{"id":3,"flag":9,"status":"c-after"}`)
		}, "took no schema snapshot"},
		{"capture dropped a change of the table after the backup", func(t *testing.T, f *fold3520) {
			seedWindow3520(t, f)
			f.captureState(t, "mysql", 100000, `{"column_count_mismatch":{"count":1,"last_at":"2026-01-01T00:00:00Z","last_file":"binlog.000001","last_pos":300,"tables":["shop.orders"]}}`)
		}, "capture dropped row changes"},
		{"capture dropped a change, the ledger names no table", func(t *testing.T, f *fold3520) {
			seedWindow3520(t, f)
			f.captureState(t, "mysql", 100000, `{"column_count_mismatch":{"count":1,"last_at":"2026-01-01T00:00:00Z","last_file":"binlog.000001","last_pos":300}}`)
		}, "capture dropped row changes"},
		{"capture dropped a change at an unknown position, after the backup by time", func(t *testing.T, f *fold3520) {
			seedWindow3520(t, f)
			f.captureState(t, "mysql", 100000, fmt.Sprintf(`{"table_not_in_snapshot":{"count":1,"last_at":%q,"tables":["shop.orders"]}}`,
				f.h0.Add(3*time.Minute).Format(time.RFC3339)))
		}, "capture dropped row changes"},
		{"the ledger is not readable", func(t *testing.T, f *fold3520) {
			seedWindow3520(t, f)
			f.captureState(t, "mysql", 100000, `[1]`)
		}, "not readable"},
		{"capture has not saved its position past the update", func(t *testing.T, f *fold3520) {
			seedWindow3520(t, f)
			f.captureState(t, "mysql", 450, "{}")
		}, "capture has saved its position up to binlog.000001:450 only"},
		{"no capture on record", func(t *testing.T, f *fold3520) {
			seedWindow3520(t, f)
			testutil.MustExec(t, f.db, "DELETE FROM stream_state")
		}, "no live capture is on record"},
		{"the source is MariaDB", func(t *testing.T, f *fold3520) {
			seedWindow3520(t, f)
			f.captureState(t, "mariadb", 100000, "{}")
		}, "MariaDB"},
		{"an unknown flavor", func(t *testing.T, f *fold3520) {
			seedWindow3520(t, f)
			f.captureState(t, "oracle", 100000, "{}")
		}, `flavor is "oracle"`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFold3520(t)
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
			if !regexp.MustCompile(`added since: [^;]*\bflag\b`).MatchString(msg) || !strings.Contains(msg, tc.want) {
				t.Errorf("refusal = %q, want it to keep \"added since: flag\" and say %q", msg, tc.want)
			}
		})
	}
}
