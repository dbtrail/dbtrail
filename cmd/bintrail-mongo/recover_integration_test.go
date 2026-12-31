//go:build integration

package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/dbtrail/dbtrail/internal/audittest"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// No t.Parallel(): the audit sink and the flags are the process's. What mongosh
// does with the script is tested in internal/mongostreamrun (TestUndo).
func TestRecover(t *testing.T) {
	audit := audittest.Install(t)
	db, name := testutil.CreateTestDB(t)
	testutil.InitIndexTables(t, db)
	at := "2026-01-02 03:04:05"
	for _, e := range []struct {
		typ           int
		pk            string
		before, after any
	}{
		{1, "1", nil, `{"_id":1,"v":"first"}`},
		{3, `a\|b`, `{"_id":"a|b","v":"second"}`, nil},
	} {
		testutil.MustExec(t, db, `INSERT INTO binlog_events (binlog_file, start_pos, end_pos, event_timestamp, schema_name, table_name, event_type, pk_values, row_before, row_after, schema_version)
			VALUES ('Timestamp(1, 1)', 1, 1, ?, 'shop', 'orders', ?, ?, ?, ?, 0)`, at, e.typ, e.pk, e.before, e.after)
	}
	run := func(args ...string) (string, error) {
		var out, errs bytes.Buffer
		rec.schema, rec.table, rec.pk, rec.output, rec.dryRun, rec.limit = "", "", "", "", false, 1000
		rootCmd.SetArgs(append([]string{"recover", "--index-dsn", testutil.IntegrationDSN(name)}, args...))
		rootCmd.SetOut(&out)
		rootCmd.SetErr(&errs)
		err := rootCmd.Execute()
		return out.String() + errs.String(), err
	}
	if out, err := run("--dry-run"); err == nil || !strings.Contains(err.Error(), "MongoDB") {
		t.Errorf("on an index of another source: %v %s", err, out)
	}
	testutil.MustExec(t, db, "INSERT INTO stream_state (id, mode, flavor, last_checkpoint, server_id) VALUES (1, 'position', 'mongodb', NOW(), 1)")
	if _, err := run(); err == nil {
		t.Error("neither --output nor --dry-run was taken")
	}
	if len(audit.Events()) != 0 {
		t.Error("a script not written was recorded")
	}

	file := filepath.Join(t.TempDir(), "undo.js")
	if out, err := run("--output", file); err != nil || !strings.Contains(out, "undoes 2 changes") {
		t.Fatalf("%v %s", err, out)
	}
	b, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	if i, j := strings.Index(string(b), `"second"`), strings.Index(string(b), `"first"`); i < 0 || j < i {
		t.Errorf("not newest first:\n%s", b)
	}
	if out, err := run("--dry-run", "--limit", "1"); err != nil || strings.Contains(out, `"first"`) || !strings.Contains(out, "// Cut at 1 changes") {
		t.Errorf("--limit 1: %v %s", err, out)
	}
	if out, err := run("--dry-run", "--schema", "shop", "--table", "orders", "--pk", "a|b"); err != nil || strings.Contains(out, `"first"`) || !strings.Contains(out, `"second"`) {
		t.Errorf("--pk: %v %s", err, out)
	}
	if out, err := run("--output", file+"2", "--schema", "none"); err != nil || !strings.Contains(out, "nothing to undo") {
		t.Errorf("no match: %v %s", err, out)
	}
	if _, err := os.Stat(file + "2"); err == nil {
		t.Error("a file was written for nothing")
	}
	audittest.CheckCoverage(t, audittest.OwnerMongoCLI, audit.Pairs())
}
