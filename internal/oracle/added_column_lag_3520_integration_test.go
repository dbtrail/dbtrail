//go:build integration

package oracle_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/metadata"
	"github.com/dbtrail/dbtrail/internal/oracle"
	"github.com/dbtrail/dbtrail/internal/reconstruct"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// TestAddedColumn_captureBehind_3520 runs real capture and the update over
// ADD COLUMNs that capture reads late (#3520). Capture takes a schema
// snapshot of the source as it is when it reads an ALTER TABLE, so with
// capture behind, the snapshot can already have a later column; the rows in
// between then have fewer columns than the snapshot and capture drops them.
// An update that filled the added columns in from the old copy would keep
// those rows' old values for good. The update must either publish exactly
// the source's rows or refuse (and the schedule then reads the source).
//
// Capture is stopped while the statements run and started again after, which
// is what a capture a few seconds behind does to the snapshot it takes.
func TestAddedColumn_captureBehind_3520(t *testing.T) {
	testutil.SkipIfNoMySQL(t)
	for _, tc := range []struct {
		name string
		// run executes the statements while capture is stopped; newer says
		// to take a schema snapshot after them, before capture starts again
		// (a snapshot newer than the ADD, as a restart can find).
		run   []string
		newer bool
		want  []string // what the refusal says, one of
	}{
		{
			name: "two ADDs with a write between them",
			run: []string{
				"UPDATE t SET v = 11 WHERE id = 1",
				"ALTER TABLE t ADD COLUMN c1 INT NOT NULL DEFAULT 5",
				"UPDATE t SET v = 22, c1 = 7 WHERE id = 2",
				"ALTER TABLE t ADD COLUMN c2 INT NULL",
				"UPDATE t SET v = 33 WHERE id = 3",
			},
			want: []string{"does not show the table as that statement left it", "capture dropped row changes"},
		},
		{
			name: "one ADD, and a schema snapshot newer than it when capture starts again",
			run: []string{
				"UPDATE t SET v = 11 WHERE id = 1",
				"ALTER TABLE t ADD COLUMN c1 INT NOT NULL DEFAULT 5",
				"UPDATE t SET v = 22, c1 = 7 WHERE id = 2",
			},
			newer: true,
			want:  []string{"capture dropped row changes"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			sourceDB, sourceName := testutil.CreateTestDB(t)
			indexDB, indexName := testutil.CreateTestDB(t)
			testutil.InitIndexTables(t, indexDB)
			hour := time.Now().UTC().Truncate(time.Hour)
			testutil.SetupPartitionedTable(t, indexDB, indexName, []time.Time{
				hour.Add(-time.Hour), hour, hour.Add(time.Hour), hour.Add(2 * time.Hour),
			})
			testutil.MustExec(t, sourceDB, "CREATE TABLE t (id INT NOT NULL PRIMARY KEY, v INT NOT NULL) ENGINE=InnoDB")
			testutil.MustExec(t, sourceDB, "INSERT INTO t VALUES (1, 10), (2, 20), (3, 30), (4, 40)")
			if _, err := metadata.TakeSnapshot(sourceDB, indexDB, []string{sourceName}); err != nil {
				t.Fatalf("TakeSnapshot: %v", err)
			}
			indexDSN := testutil.IntegrationDSN(indexName)
			serverID := uint32(93520 + len(tc.run))
			captureErr, stop := startCapture(t, indexDB, indexDSN, sourceName, serverID)

			// The backup: the table at a position capture has passed.
			p0, err := oracle.ReadPosition(sourceDB)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := oracle.WaitCaptured(ctx, indexDB, captureErr, p0, 60*time.Second); err != nil {
				t.Fatal(err)
			}
			t0, err := oracle.ServerNow(ctx, sourceDB)
			if err != nil {
				t.Fatal(err)
			}
			root, err := os.MkdirTemp("", "added-3520-")
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { os.RemoveAll(root) })
			writeBackup3520(t, sourceDB, sourceName, root, t0, p0)
			time.Sleep(1100 * time.Millisecond)

			// Capture behind: stopped while the statements run.
			stop()
			for _, s := range tc.run {
				testutil.MustExec(t, sourceDB, s)
			}
			if tc.newer {
				if _, err := metadata.TakeSnapshot(sourceDB, indexDB, []string{sourceName}); err != nil {
					t.Fatalf("TakeSnapshot: %v", err)
				}
			}
			captureErr, stop = startCapture(t, indexDB, indexDSN, sourceName, serverID)
			defer stop()
			p1, err := oracle.ReadPosition(sourceDB)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := oracle.WaitCaptured(ctx, indexDB, captureErr, p1, 60*time.Second); err != nil {
				t.Fatal(err)
			}
			time.Sleep(1100 * time.Millisecond)
			at, err := oracle.ServerNow(ctx, sourceDB)
			if err != nil {
				t.Fatal(err)
			}

			_, failures, err := reconstruct.ReconstructTablesDetailed(ctx, reconstruct.FullTableConfig{
				IndexDSN: indexDSN, BaselineSrc: root, Tables: []string{sourceName + ".t"}, At: at,
				OutputDir: root, OutputFormat: reconstruct.OutputFormatParquet,
			})
			if err == nil {
				got := readCopy3520(t, root, sourceName, at)
				want := readSource3520(t, sourceDB)
				if got != want {
					t.Fatalf("the update published rows the source does not have:\ncopy:   %s\nsource: %s", got, want)
				}
				return
			}
			if len(failures) != 1 || !errors.Is(failures[0].Err, reconstruct.ErrSchemaChanged) {
				t.Fatalf("update: err=%v failures=%+v; want it published exactly, or refused for the shape", err, failures)
			}
			msg := failures[0].Err.Error()
			t.Logf("refusal: %s", msg)
			for _, w := range tc.want {
				if strings.Contains(msg, w) {
					return
				}
			}
			t.Errorf("the refusal does not say why the added columns are not filled in (one of %q)", tc.want)
		})
	}
}

// writeBackup3520 writes table t of schema, read from the source, as a
// complete snapshot at at, anchored at pos.
func writeBackup3520(t *testing.T, db *sql.DB, schema, root string, at time.Time, pos oracle.Position) {
	t.Helper()
	var name, ddl string
	if err := db.QueryRow("SHOW CREATE TABLE t").Scan(&name, &ddl); err != nil {
		t.Fatal(err)
	}
	ddl += ";\n"
	cols, err := baseline.ParseSchemaText(ddl)
	if err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(root, reconstruct.SnapshotDirName(at))
	ts := at.UTC().Format(time.RFC3339)
	w, err := baseline.NewWriter(filepath.Join(dir, schema, "t.parquet"), cols, baseline.WriterConfig{
		Compression: "none", RowGroupSize: 100,
		Metadata: map[string]string{
			baseline.MetaKeyCreateTableSQL:    ddl,
			baseline.MetaKeyBinlogFile:        pos.File,
			baseline.MetaKeyBinlogPos:         strconv.FormatUint(pos.Pos, 10),
			baseline.MetaKeySnapshotTimestamp: ts,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	rows, err := db.Query("SELECT id, v FROM t ORDER BY id")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	for rows.Next() {
		var id, v string
		if err := rows.Scan(&id, &v); err != nil {
			t.Fatal(err)
		}
		if err := w.WriteRow([]string{id, v}, []bool{false, false}); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if err := baseline.WriteSuccessMarker(dir); err != nil {
		t.Fatal(err)
	}
}

// readSource3520 and readCopy3520 render every row of t as id=v/c1/c2.
func readSource3520(t *testing.T, db *sql.DB) string {
	t.Helper()
	return render3520(t, db, "t", "CHAR", columns3520(t, db, "SELECT * FROM t LIMIT 0"))
}

func readCopy3520(t *testing.T, root, schema string, at time.Time) string {
	t.Helper()
	base, _, _, err := reconstruct.FindBaseline(context.Background(), root, schema, "t", at)
	if err != nil {
		t.Fatalf("FindBaseline: %v", err)
	}
	ddb, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer ddb.Close()
	src := fmt.Sprintf("read_parquet('%s')", base)
	return render3520(t, ddb, src, "VARCHAR", columns3520(t, ddb, "SELECT * FROM "+src+" LIMIT 0"))
}

func columns3520(t *testing.T, db *sql.DB, q string) []string {
	t.Helper()
	rows, err := db.Query(q)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	cols, err := rows.Columns()
	if err != nil {
		t.Fatal(err)
	}
	return cols
}

func render3520(t *testing.T, db *sql.DB, from, castTo string, cols []string) string {
	t.Helper()
	var sel []string
	for _, c := range []string{"id", "v", "c1", "c2"} {
		has := false
		for _, have := range cols {
			has = has || strings.EqualFold(have, c)
		}
		if has {
			sel = append(sel, "CAST("+c+" AS "+castTo+")")
		} else {
			sel = append(sel, "'-'")
		}
	}
	rows, err := db.Query("SELECT " + strings.Join(sel, ", ") + " FROM " + from + " ORDER BY id")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var f [4]sql.NullString
		if err := rows.Scan(&f[0], &f[1], &f[2], &f[3]); err != nil {
			t.Fatal(err)
		}
		var cells []string
		for _, x := range f {
			if x.Valid {
				cells = append(cells, x.String)
			} else {
				cells = append(cells, "NULL")
			}
		}
		out = append(out, cells[0]+"="+strings.Join(cells[1:], "/"))
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return strings.Join(out, " ")
}
