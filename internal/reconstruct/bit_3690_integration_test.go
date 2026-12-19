//go:build integration

package reconstruct_test

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/hex"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/config"
	"github.com/dbtrail/dbtrail/internal/event"
	"github.com/dbtrail/dbtrail/internal/indexer"
	"github.com/dbtrail/dbtrail/internal/metadata"
	"github.com/dbtrail/dbtrail/internal/parser"
	"github.com/dbtrail/dbtrail/internal/reconstruct"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

var bitCols3690 = []string{"b1", "b8", "b9", "b64"}

// TestBitColumns_copyMatchesMySQL_3690 runs the whole chain on a real MySQL:
// a table with BIT(1), BIT(8), BIT(9) and BIT(64) columns, a baseline written
// from the server's own bytes, UPDATEs and an INSERT through the real binary
// log (parser, indexer, query engine), then a refresh that writes the copy as
// Parquet, once as a full table file and once as a table delta. Every BIT
// value read back from the copy must be the bytes MySQL returns for it.
// Before #3690 the rows that came through the binary log held the number's
// decimal text (6 stored as "6", 0x36).
func TestBitColumns_copyMatchesMySQL_3690(t *testing.T) {
	testutil.SkipIfNoMySQL(t)
	ctx := context.Background()

	sourceDB, sourceName := testutil.CreateTestDB(t)
	indexDB, indexName := testutil.CreateTestDB(t)
	if err := indexer.CreateIndexTables(ctx, indexDB, 48, false, nil); err != nil {
		t.Fatalf("CreateIndexTables: %v", err)
	}
	if err := indexer.EnsureSchema(indexDB); err != nil {
		t.Fatalf("EnsureSchema: %v", err)
	}

	testutil.MustExec(t, sourceDB, `CREATE TABLE bt (
		id  INT PRIMARY KEY,
		b1  BIT(1) NULL,
		b8  BIT(8) NULL,
		b9  BIT(9) NULL,
		b64 BIT(64) NULL
	)`)
	testutil.MustExec(t, sourceDB, `INSERT INTO bt VALUES
		(1, b'0', 5, 1, 1),
		(2, b'1', 0, 256, 0),
		(3, b'1', 255, 511, 18446744073709551615),
		(4, NULL, NULL, NULL, NULL)`)

	stats, err := metadata.TakeSnapshot(sourceDB, indexDB, []string{sourceName})
	if err != nil {
		t.Fatalf("TakeSnapshot: %v", err)
	}
	res, err := metadata.NewResolver(indexDB, stats.SnapshotID)
	if err != nil {
		t.Fatalf("NewResolver: %v", err)
	}

	// The baseline, from the bytes the server returns, which is what a
	// --hex-blob dump writes; anchored where the binary log window opens.
	testutil.MustExec(t, sourceDB, "FLUSH BINARY LOGS")
	binlogFile, binlogPos, err := config.CurrentBinlogPosition(sourceDB)
	if err != nil {
		t.Fatalf("CurrentBinlogPosition: %v", err)
	}
	baseAt := time.Now().UTC().Truncate(time.Second)
	root := t.TempDir()
	writeBitBaseline(t, sourceDB, root, sourceName, baseAt, binlogFile, binlogPos)
	time.Sleep(1100 * time.Millisecond) // the changes come after the baseline's second

	testutil.MustExec(t, sourceDB, `UPDATE bt SET b1 = 1, b8 = 6, b9 = 1, b64 = 18446744073709551615 WHERE id = 1`)
	testutil.MustExec(t, sourceDB, `UPDATE bt SET b8 = 255, b9 = 257, b64 = 9223372036854775808 WHERE id = 2`)
	testutil.MustExec(t, sourceDB, `INSERT INTO bt VALUES (5, b'1', 128, 2, 65536)`)
	indexBinlog(t, ctx, sourceDB, indexDB, res, sourceName, binlogFile)

	fold := func(deltas bool) time.Time {
		t.Helper()
		at := time.Now().UTC().Add(time.Second)
		_, failures, err := reconstruct.ReconstructTablesDetailed(ctx, reconstruct.FullTableConfig{
			IndexDSN: testutil.BaseDSN() + "/" + indexName, BaselineSrc: root, Tables: []string{sourceName + ".bt"},
			At: at, OutputDir: root, OutputFormat: reconstruct.OutputFormatParquet, TableDeltas: deltas,
		})
		if err != nil || len(failures) > 0 {
			t.Fatalf("refresh: err %v, failures %+v", err, failures)
		}
		return at
	}

	// A full table file.
	at := fold(false)
	compareBitCopy(t, ctx, sourceDB, root, sourceName, at, "full file", false)

	// More changes, written as a table delta over that file.
	time.Sleep(1100 * time.Millisecond)
	testutil.MustExec(t, sourceDB, "FLUSH BINARY LOGS")
	binlogFile2, _, err := config.CurrentBinlogPosition(sourceDB)
	if err != nil {
		t.Fatalf("CurrentBinlogPosition: %v", err)
	}
	testutil.MustExec(t, sourceDB, `UPDATE bt SET b8 = 6, b9 = 300, b64 = 2 WHERE id = 3`)
	testutil.MustExec(t, sourceDB, `UPDATE bt SET b1 = 0, b8 = 1, b9 = 0, b64 = 9223372036854775807 WHERE id = 4`)
	indexBinlog(t, ctx, sourceDB, indexDB, res, sourceName, binlogFile2)
	at = fold(true)
	compareBitCopy(t, ctx, sourceDB, root, sourceName, at, "table delta", true)

	// A captured BIT value with no exact bytes FAILS the table: one
	// TableFailure naming the column, so the refresh publishes nothing,
	// never a table set aside or skipped while the others publish. MySQL
	// never sends a fractional BIT, so the value is put in the index by hand.
	time.Sleep(1100 * time.Millisecond)
	testutil.MustExec(t, sourceDB, "FLUSH BINARY LOGS")
	binlogFile3, _, err := config.CurrentBinlogPosition(sourceDB)
	if err != nil {
		t.Fatalf("CurrentBinlogPosition: %v", err)
	}
	testutil.MustExec(t, sourceDB, `UPDATE bt SET b8 = 7 WHERE id = 5`)
	indexBinlog(t, ctx, sourceDB, indexDB, res, sourceName, binlogFile3)
	res3, err := indexDB.Exec(`UPDATE binlog_events SET row_after = JSON_SET(row_after, '$.b8', 5.5)
		WHERE table_name = 'bt' AND binlog_file = ?`, binlogFile3)
	if err != nil {
		t.Fatalf("corrupt the indexed value: %v", err)
	}
	if n, _ := res3.RowsAffected(); n != 1 {
		t.Fatalf("corrupted %d indexed events, want 1", n)
	}
	reports, failures, err := reconstruct.ReconstructTablesDetailed(ctx, reconstruct.FullTableConfig{
		IndexDSN: testutil.BaseDSN() + "/" + indexName, BaselineSrc: root, Tables: []string{sourceName + ".bt"},
		At: time.Now().UTC().Add(time.Second), OutputDir: root, OutputFormat: reconstruct.OutputFormatParquet, TableDeltas: true,
	})
	if err == nil || len(failures) != 1 || failures[0].Table != "bt" {
		t.Fatalf("refresh over a BIT value with no exact bytes: err %v, failures %+v; want exactly one failure of bt", err, failures)
	}
	if msg := failures[0].Err.Error(); !strings.Contains(msg, `column "b8"`) || !strings.Contains(msg, "has no exact bytes") {
		t.Errorf("the failure does not name the column and the reason: %s", msg)
	}
	for _, r := range reports {
		if r.Table == "bt" {
			t.Errorf("bt has a report (left out: %q) next to its failure; a refused table must fail, not be set aside", r.LeftOut)
		}
	}
	t.Logf("refused refresh: %v", failures[0].Err)
}

func writeBitBaseline(t *testing.T, sourceDB *sql.DB, root, dbName string, at time.Time, file string, pos uint32) {
	t.Helper()
	var name, create string
	if err := sourceDB.QueryRow("SHOW CREATE TABLE bt").Scan(&name, &create); err != nil {
		t.Fatalf("SHOW CREATE TABLE: %v", err)
	}
	create += ";\n"
	cols, err := baseline.ParseSchemaText(create)
	if err != nil {
		t.Fatalf("ParseSchemaText: %v", err)
	}
	snapDir := filepath.Join(root, strings.ReplaceAll(at.Format(time.RFC3339), ":", "-"))
	if err := os.MkdirAll(filepath.Join(snapDir, dbName), 0o755); err != nil {
		t.Fatal(err)
	}
	w, err := baseline.NewWriter(filepath.Join(snapDir, dbName, "bt.parquet"), cols, baseline.WriterConfig{
		Compression: "none", RowGroupSize: 100,
		Metadata: map[string]string{
			baseline.MetaKeyCreateTableSQL:    create,
			baseline.MetaKeyBinlogFile:        file,
			baseline.MetaKeyBinlogPos:         fmt.Sprint(pos),
			baseline.MetaKeySnapshotTimestamp: at.Format(time.RFC3339),
		},
	})
	if err != nil {
		t.Fatalf("baseline.NewWriter: %v", err)
	}
	src := readSourceBits(t, sourceDB)
	for _, id := range sortedIDs(src) {
		values, nulls := []string{fmt.Sprint(id)}, []bool{false}
		for _, b := range src[id] {
			if b == nil {
				values, nulls = append(values, ""), append(nulls, true)
				continue
			}
			// mydumper --hex-blob's spelling of the column's bytes.
			values, nulls = append(values, "0x"+hex.EncodeToString(b)), append(nulls, false)
		}
		if err := w.WriteRow(values, nulls); err != nil {
			t.Fatalf("WriteRow: %v", err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	if err := baseline.WriteSuccessMarker(snapDir); err != nil {
		t.Fatalf("WriteSuccessMarker: %v", err)
	}
}

// indexBinlog closes the current binary log, parses it and indexes its events.
func indexBinlog(t *testing.T, ctx context.Context, sourceDB, indexDB *sql.DB, res *metadata.Resolver, dbName, file string) {
	t.Helper()
	testutil.MustExec(t, sourceDB, "FLUSH BINARY LOGS")
	tmp := t.TempDir()
	testutil.CopyContainerDataFile(t, "bintrail-test-mysql", file, filepath.Join(tmp, file))
	p := parser.New(tmp, res, parser.Filters{Schemas: map[string]bool{dbName: true}}, nil)
	evCh := make(chan event.Event, 100)
	parseErr := make(chan error, 1)
	go func() {
		defer close(evCh)
		parseErr <- p.ParseFile(ctx, file, evCh)
	}()
	var events []event.Event
	for ev := range evCh {
		events = append(events, ev)
	}
	if err := <-parseErr; err != nil {
		t.Fatalf("ParseFile: %v", err)
	}
	if len(events) == 0 {
		t.Fatal("no events parsed from the binary log")
	}
	if _, err := indexer.New(indexDB, 1000).InsertBatch(events); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}
}

// readSourceBits reads every row's BIT columns as the bytes MySQL returns.
func readSourceBits(t *testing.T, db *sql.DB) map[int][][]byte {
	t.Helper()
	return scanBits(t, db, "SELECT id, b1, b8, b9, b64 FROM bt")
}

func scanBits(t *testing.T, db *sql.DB, q string) map[int][][]byte {
	t.Helper()
	rows, err := db.Query(q)
	if err != nil {
		t.Fatalf("%s: %v", q, err)
	}
	defer rows.Close()
	out := map[int][][]byte{}
	for rows.Next() {
		var id int
		vals := make([][]byte, len(bitCols3690))
		dest := []any{&id}
		for i := range vals {
			dest = append(dest, &vals[i])
		}
		if err := rows.Scan(dest...); err != nil {
			t.Fatalf("scan: %v", err)
		}
		for i := range vals {
			if vals[i] != nil {
				vals[i] = bytes.Clone(vals[i])
			}
		}
		out[id] = vals
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

func sortedIDs(m map[int][][]byte) []int { return slices.Sorted(maps.Keys(m)) }

// compareBitCopy reads the newest copy of bt (through its table delta chain
// when one is beside it) and compares every BIT value with MySQL's bytes.
func compareBitCopy(t *testing.T, ctx context.Context, sourceDB *sql.DB, root, dbName string, at time.Time, label string, wantChain bool) {
	t.Helper()
	base, _, _, err := reconstruct.FindBaseline(ctx, root, dbName, "bt", at)
	if err != nil {
		t.Fatalf("%s: FindBaseline: %v", label, err)
	}
	src := "read_parquet('" + base + "')"
	chain, err := baseline.ListTableDelta(ctx, base)
	if err == nil && chain != nil {
		posdel, upserts := baseline.TableDeltaGlobs(base)
		src = "(" + baseline.TableDeltaStateSQL("'"+base+"'", "'"+posdel+"'", "'"+upserts+"'", base, "") + ")"
	}
	ddb, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer ddb.Close()
	got := scanBits(t, ddb, "SELECT id, b1, b8, b9, b64 FROM "+src)
	want := readSourceBits(t, sourceDB)
	if len(got) != len(want) {
		t.Fatalf("%s: the copy holds %d rows, MySQL %d", label, len(got), len(want))
	}
	for _, id := range sortedIDs(want) {
		for i, c := range bitCols3690 {
			g, w := got[id][i], want[id][i]
			if (g == nil) != (w == nil) || !bytes.Equal(g, w) {
				t.Errorf("%s: row %d %s: the copy holds %x (null=%v), MySQL %x (null=%v)", label, id, c, g, g == nil, w, w == nil)
			}
		}
		t.Logf("%s: row %d copy %x, MySQL %x", label, id, got[id], want[id])
	}
	if (chain != nil) != wantChain {
		t.Errorf("%s: read through a table delta chain: %v, want %v", label, chain != nil, wantChain)
	}
}
