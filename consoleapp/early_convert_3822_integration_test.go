//go:build integration

package consoleapp

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/console"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// #3822 against a real server and the real mydumper: a full read whose copy
// is written while mydumper dumps publishes what the read that converts
// after the dump publishes, and the files mydumper named were read by the
// conversion that ran beside it.
func TestIntegrationFullReadConvertsWhileTheDumpRuns_3822(t *testing.T) {
	if _, err := exec.LookPath("mydumper"); err != nil {
		if os.Getenv(requireMydumperEnv) == "1" {
			t.Fatalf("%s=1 and mydumper is not on PATH", requireMydumperEnv)
		}
		t.Skip("mydumper is not on PATH")
	}
	db, name := testutil.CreateTestDB(t)
	for _, q := range []string{
		"CREATE TABLE items (id INT PRIMARY KEY, name VARCHAR(40), born DATETIME(3), price DECIMAL(10,2), doc JSON)",
		"INSERT INTO items VALUES (1,'one','2026-01-02 03:04:05.678',1.50,'{\"a\":1}'),(2,'two',NULL,NULL,NULL),(3,'three','2026-03-04 00:00:00',3.00,'[1,2]')",
		"CREATE TABLE notes (k VARCHAR(16) PRIMARY KEY, body TEXT)",
		"INSERT INTO notes VALUES ('a','first'),('b','second')",
		"CREATE TABLE nothing (id INT PRIMARY KEY)",
		"CREATE VIEW big_items AS SELECT * FROM items WHERE id > 1",
	} {
		if _, err := db.Exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	oldOn, oldHook := upConsoleBaselineEarlyConvert, earlyConversionStarted
	t.Cleanup(func() { upConsoleBaselineEarlyConvert, earlyConversionStarted = oldOn, oldHook })

	read := func(early bool) (dumpOutcome, []*baseline.EarlyConversion) {
		t.Helper()
		var started []*baseline.EarlyConversion
		upConsoleBaselineEarlyConvert = early
		earlyConversionStarted = func(e *baseline.EarlyConversion) { started = append(started, e) }
		s := newBaselineSupervisor(context.Background(), t.TempDir(), baseline.LockModeFTWRL)
		out, err := s.execute(console.BaselineRequest{
			ServerID: "s1", ServerName: "shop-db",
			SourceDSN: testutil.BaseDSN() + "/", Schemas: []string{name}, LocalDir: t.TempDir(),
		})
		if err != nil {
			t.Fatalf("full read (early %v): %v", early, err)
		}
		if _, err := os.Stat(filepath.Join(out.snapDir, baseline.SuccessMarker)); err != nil {
			t.Errorf("early %v: the snapshot is not marked complete: %v", early, err)
		}
		return out, started
	}

	after, started := read(false)
	if len(started) != 0 {
		t.Fatalf("with the setting off, %d early conversions started", len(started))
	}
	beside, started := read(true)
	if len(started) != 1 {
		t.Fatalf("with the setting on, %d early conversions started, want 1", len(started))
	}
	if started[0].BytesConverted() == 0 {
		t.Error("the conversion beside the dump read no file mydumper named")
	}
	if beside.stats.TablesProcessed != after.stats.TablesProcessed || beside.stats.RowsWritten != after.stats.RowsWritten ||
		beside.stats.TablesProcessed != 3 || beside.stats.RowsWritten != 5 {
		t.Errorf("beside the dump: %d tables and %d rows; after it: %d and %d; want 3 and 5",
			beside.stats.TablesProcessed, beside.stats.RowsWritten, after.stats.TablesProcessed, after.stats.RowsWritten)
	}
	if _, err := os.Stat(filepath.Join(beside.snapDir, baseline.EarlyDir)); !os.IsNotExist(err) {
		t.Errorf("the early conversion's folder is in the published snapshot: %v", err)
	}
	for _, table := range []string{"items", "notes", "nothing"} {
		a := tableDigest3822(t, filepath.Join(after.snapDir, name, table+".parquet"))
		b := tableDigest3822(t, filepath.Join(beside.snapDir, name, table+".parquet"))
		if a == "" || a != b {
			t.Errorf("%s: content digest %q beside the dump, %q after it", table, b, a)
		}
	}
}

func tableDigest3822(t *testing.T, path string) string {
	t.Helper()
	md, err := baseline.ReadParquetMetadata(path)
	if err != nil {
		t.Fatalf("%s: %v", path, err)
	}
	if md.ContentDigest == "" {
		return ""
	}
	return fmt.Sprintf("%s/%d", md.ContentDigest, md.RowCount)
}
