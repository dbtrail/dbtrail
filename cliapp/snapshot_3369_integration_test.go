//go:build integration

package cliapp

import (
	"context"
	"strings"
	"testing"

	"github.com/dbtrail/dbtrail/internal/metadata"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// `bintrail snapshot` against a scope with a table without a primary key
// (#3369): it writes the snapshot, leaves that table out and records it,
// where it used to refuse. Run again once the table has a key, it includes
// the table while another table still has none, which is the documented way
// to bring a left-out table in. With nothing capturable it still refuses.
func TestRunSnapshot_leavesOutAKeylessTable_3369(t *testing.T) {
	sourceDB, src := testutil.CreateTestDB(t)
	indexDB, idx := testutil.CreateTestDB(t)
	testutil.InitIndexTables(t, indexDB)
	testutil.MustExec(t, sourceDB, `CREATE TABLE orders (id INT PRIMARY KEY)`)
	testutil.MustExec(t, sourceDB, `CREATE TABLE audit_log (msg VARCHAR(50))`)
	testutil.MustExec(t, sourceDB, `CREATE TABLE scratch (msg VARCHAR(50))`)

	prev := [4]string{snapshotSourceDSN, snapshotIndexDSN, snapshotSchemas, snapshotFormat}
	t.Cleanup(func() {
		snapshotSourceDSN, snapshotIndexDSN, snapshotSchemas, snapshotFormat = prev[0], prev[1], prev[2], prev[3]
	})
	snapshotSourceDSN, snapshotIndexDSN, snapshotSchemas, snapshotFormat =
		testutil.IntegrationDSN(src), testutil.IntegrationDSN(idx), src, "text"
	snapshotCmd.SetContext(context.Background())

	run := func() error { return runSnapshot(snapshotCmd, nil) }
	if err := run(); err != nil {
		t.Fatalf("bintrail snapshot refused a scope it can capture most of: %v", err)
	}
	r, err := metadata.NewResolver(indexDB, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.Resolve(src, "orders"); err != nil {
		t.Errorf("orders is not in the snapshot: %v", err)
	}
	for _, tb := range []string{"audit_log", "scratch"} {
		if reason, ok := r.ExclusionReason(src, tb); !ok || reason != metadata.ExclusionReasonNoPrimaryKey {
			t.Errorf("%s: exclusion %q (%v), want %q", tb, reason, ok, metadata.ExclusionReasonNoPrimaryKey)
		}
	}

	testutil.MustExec(t, sourceDB, `ALTER TABLE audit_log ADD COLUMN id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY FIRST`)
	if err := run(); err != nil {
		t.Fatalf("re-run after adding the key, with scratch still key-less: %v", err)
	}
	r, err = metadata.NewResolver(indexDB, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.Resolve(src, "audit_log"); err != nil {
		t.Errorf("audit_log has its key and is still not in the snapshot: %v", err)
	}

	testutil.MustExec(t, sourceDB, `DROP TABLE orders`)
	testutil.MustExec(t, sourceDB, `DROP TABLE audit_log`)
	err = run()
	if err == nil || !strings.Contains(err.Error(), "no table in scope can be captured") {
		t.Errorf("only a key-less table left: %v, want the nothing-to-capture refusal", err)
	}
}
