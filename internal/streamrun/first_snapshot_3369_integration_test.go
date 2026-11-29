//go:build integration

package streamrun

import (
	"bytes"
	"context"
	"testing"

	gomysql "github.com/go-mysql-org/go-mysql/mysql"

	"github.com/dbtrail/dbtrail/internal/status"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// #3369, through One(), the entry point the CLI and both daemons use, on a
// fresh index: the source holds a table with a key and one without.
//
// Before #3369 the first schema snapshot refused over the key-less table and
// One returned "auto-snapshot failed" before capturing anything. Now:
//
//  1. capture starts, and the keyed table is captured;
//  2. a write to the key-less table is skipped (counted as
//     table_excluded_from_snapshot) and does not stop the stream;
//  3. ALTER TABLE ... ADD PRIMARY KEY on it reaches the DDL hook, which takes
//     a new snapshot that includes it, so the next write to it IS captured;
//  4. the current snapshot then leaves no table out.
func TestIntegrationFirstSnapshotLeavesOutAKeylessTable_3369(t *testing.T) {
	indexDB, indexName := testutil.CreateTestDB(t)
	testutil.InitIndexTables(t, indexDB)
	sourceDB, sourceName := testutil.CreateTestDB(t)

	var logBin string
	if err := sourceDB.QueryRow("SELECT @@log_bin").Scan(&logBin); err != nil || logBin != "1" {
		t.Skip("skipping: binary logging not enabled on test MySQL")
	}
	testutil.MustExec(t, sourceDB, `CREATE TABLE orders (id INT PRIMARY KEY, amount INT NOT NULL)`)
	testutil.MustExec(t, sourceDB, `CREATE TABLE audit_log (msg VARCHAR(50) NOT NULL)`)

	count := func(table string) int {
		var n int
		if err := indexDB.QueryRow(`SELECT COUNT(*) FROM binlog_events WHERE schema_name = ? AND table_name = ?`,
			sourceName, table).Scan(&n); err != nil {
			t.Fatalf("count %s: %v", table, err)
		}
		return n
	}
	cfg := Config{
		IndexDSN:   testutil.IntegrationDSN(indexName),
		SourceDSN:  testutil.IntegrationDSN(sourceName),
		Flavor:     gomysql.MySQLFlavor,
		ServerID:   99369,
		BatchSize:  1,
		Schemas:    sourceName,
		Checkpoint: 1,
		GapTimeout: 30,
		Format:     "text",
		SSLMode:    "preferred",
		Deps:       testStreamDeps(),
	}
	writes := func() {
		testutil.MustExec(t, sourceDB, `INSERT INTO audit_log (msg) VALUES ('before the key')`)
		testutil.MustExec(t, sourceDB, `INSERT INTO orders (id, amount) VALUES (1, 10)`)
		testutil.MustExec(t, sourceDB, `ALTER TABLE audit_log ADD COLUMN id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY FIRST`)
		testutil.MustExec(t, sourceDB, `INSERT INTO audit_log (msg) VALUES ('after the key')`)
		testutil.MustExec(t, sourceDB, `INSERT INTO orders (id, amount) VALUES (2, 20)`)
	}
	done := func() bool { return count("orders") >= 2 && count("audit_log") >= 1 }
	if err := runOneUntil(t, cfg, true, writes, done); err != nil {
		t.Fatalf("the stream stopped: %v", err)
	}

	if got := count("orders"); got != 2 {
		t.Errorf("orders: %d events, want 2", got)
	}
	// Exactly one audit_log event: the write after the key. The one before it
	// was skipped, and adding the key does not bring it back.
	var pk, after string
	if err := indexDB.QueryRow(`SELECT pk_values, JSON_UNQUOTE(JSON_EXTRACT(row_after, '$.msg')) FROM binlog_events
		WHERE schema_name = ? AND table_name = 'audit_log'`, sourceName).Scan(&pk, &after); err != nil {
		t.Fatalf("the write after the key was not captured as one event: %v (events: %d)", err, count("audit_log"))
	}
	// The ALTER numbers the row already there 1, so the new row is 2.
	if after != "after the key" || pk != "2" {
		t.Errorf("audit_log event = pk %q msg %q, want pk 2 'after the key'", pk, after)
	}

	// The first snapshot recorded the exclusion.
	var firstExcluded int
	if err := indexDB.QueryRow(`SELECT COUNT(*) FROM snapshot_exclusions
		WHERE snapshot_id = (SELECT MIN(snapshot_id) FROM schema_snapshots) AND schema_name = ? AND table_name = 'audit_log'`,
		sourceName).Scan(&firstExcluded); err != nil {
		t.Fatalf("read snapshot_exclusions: %v", err)
	}
	if firstExcluded != 1 {
		t.Errorf("the first snapshot did not record audit_log as left out (%d rows)", firstExcluded)
	}

	// The skipped write is on record, under the reason that names the fix.
	stream, err := status.LoadStreamState(context.Background(), indexDB)
	if err != nil || stream == nil {
		t.Fatalf("LoadStreamState: %v (%v)", err, stream)
	}
	ledger, ok := stream.ParseCaptureSkips()
	if !ok {
		t.Fatalf("ledger not readable: %+v", stream.CaptureSkips)
	}
	if e := ledger[status.CaptureSkipReasonTableExcludedFromSnapshot]; e.Count != 1 {
		t.Errorf("skips = %s, want 1 table_excluded_from_snapshot", stream.CaptureSkips.String)
	}
	// What `bintrail status` says about it, generated from this run's data.
	var text bytes.Buffer
	status.WriteStatus(&text, nil, nil, nil, nil, nil, stream)
	t.Logf("status after the run:\n%s", text.String())

	// The current snapshot (the DDL hook's) leaves nothing out.
	capture := status.LoadTableCapture(context.Background(), indexDB)
	if capture.State != status.TableCaptureChecked || len(capture.Uncaptured) != 0 || capture.TablesCaptured() != 2 {
		t.Errorf("table capture = %+v, want 2 captured and none left out", capture)
	}
}
