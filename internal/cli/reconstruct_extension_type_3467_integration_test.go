//go:build integration

package cli

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/metadata"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// #3467 through `bintrail reconstruct`: the row a build before the fix stored
// under a snapshot that held a column of an extension type is refused, also
// after the column was dropped (snapshot 2 holds the table without it).
func TestIntegrationReconstructRefusesExtensionTypedRows_3467(t *testing.T) {
	db, dbName, dsn, baseDir, snapTime := auditOrdersBaseline(t, false)
	testutil.MustExec(t, db, `INSERT INTO schema_snapshots
		(snapshot_id, snapshot_time, schema_name, table_name, column_name,
		 ordinal_position, column_key, data_type, column_type, is_nullable, is_generated)
		VALUES (1, ?, ?, 'orders', 'u', 3, '', 'vsql_uuid.uuid', 'vsql_uuid.uuid', 'YES', 0)`,
		snapTime.Format("2006-01-02 15:04:05"), dbName)
	testutil.MustExec(t, db, "UPDATE binlog_events SET schema_version = 1")
	for i, c := range [][3]string{{"id", "PRI", "int"}, {"status", "", "varchar"}} {
		testutil.MustExec(t, db, `INSERT INTO schema_snapshots
			(snapshot_id, snapshot_time, schema_name, table_name, column_name,
			 ordinal_position, column_key, data_type, column_type, is_nullable, is_generated)
			VALUES (2, ?, ?, 'orders', ?, ?, ?, ?, ?, 'YES', 0)`,
			snapTime.Add(50*time.Minute).Format("2006-01-02 15:04:05"), dbName, c[0], i+1, c[1], c[2], c[2])
	}
	resetReconstructGlobals(t)
	recIndexDSN, recSchema, recTable, recPK, recPKColumns = dsn, dbName, "orders", "2", "id"
	recBaselineDir = baseDir
	recAt = snapTime.Add(time.Hour).Format("2006-01-02 15:04:05")
	err := runReconstruct(newQueryTestCmd(), nil)
	if !errors.Is(err, metadata.ErrExtensionType) || !strings.Contains(err.Error(), "column u is vsql_uuid.uuid") {
		t.Fatalf("runReconstruct = %v, want the extension-type refusal", err)
	}
}

// #3467: a table captured clean under snapshot 1, then an ALTER TABLE adds a
// UUID column and snapshot 2 leaves it out; capture records nothing after
// that. A reconstruct at a later moment must not answer with the state from
// before the ALTER as if nothing changed. Adapted from the review of #3591.
func TestIntegrationReconstructRefusesTableLeftOutNow_3467(t *testing.T) {
	db, dbName, dsn, baseDir, snapTime := auditOrdersBaseline(t, false)
	testutil.MustExec(t, db, "UPDATE binlog_events SET schema_version = 1")
	testutil.MustExec(t, db, metadata.DDLSnapshotExclusions)
	testutil.MustExec(t, db, `INSERT INTO schema_snapshots
		(snapshot_id, snapshot_time, schema_name, table_name, column_name,
		 ordinal_position, column_key, data_type, column_type, is_nullable, is_generated)
		VALUES (2, ?, ?, 'other', 'id', 1, 'PRI', 'int', 'int', 'NO', 0)`,
		snapTime.Add(40*time.Minute).Format("2006-01-02 15:04:05"), dbName)
	testutil.MustExec(t, db, "INSERT INTO snapshot_exclusions (snapshot_id, schema_name, table_name, reason) VALUES (2, ?, 'orders', 'extension type: column u is vsql_uuid.uuid')", dbName)
	resetReconstructGlobals(t)
	recIndexDSN, recSchema, recTable, recPK, recPKColumns = dsn, dbName, "orders", "2", "id"
	recBaselineDir = baseDir
	recAt = snapTime.Add(90 * time.Minute).Format("2006-01-02 15:04:05")
	err := runReconstruct(newQueryTestCmd(), nil)
	if !errors.Is(err, metadata.ErrExtensionType) || !strings.Contains(err.Error(), "column u is vsql_uuid.uuid") {
		t.Fatalf("runReconstruct = %v, want the extension-type refusal", err)
	}
}
