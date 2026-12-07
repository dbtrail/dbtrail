//go:build integration

package mcptools

import (
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/metadata"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// #3467 through the MCP reconstruct tool: a row a build before the fix stored
// for a table with a column of an extension type is refused with the reason,
// also after the column was dropped (the row was captured under snapshot 1).
func TestIntegrationReconstructToolExtensionType_3467(t *testing.T) {
	db, dbName := testutil.CreateTestDB(t)
	testutil.InitIndexTables(t, db)
	testutil.InsertSnapshot(t, db, 1, "2026-06-01 00:00:00", "app", "users", "id", 1, "PRI", "int", "NO")
	testutil.InsertSnapshot(t, db, 1, "2026-06-01 00:00:00", "app", "users", "name", 2, "", "varchar", "YES")
	testutil.InsertSnapshot(t, db, 1, "2026-06-01 00:00:00", "app", "users", "u", 3, "", "vsql_uuid.uuid", "YES")
	testutil.InsertEvent(t, db, "bin.000001", 4, 40, "2026-06-01 12:00:00", nil, "app", "users", 2, "1",
		[]byte(`["u"]`), []byte(`{"id":1,"name":"alice","u":null}`), []byte("{\"id\":1,\"name\":\"alice\",\"u\":\"�No�\"}"))
	testutil.MustExec(t, db, "UPDATE binlog_events SET schema_version = 1")
	// The column dropped since: the newest snapshot holds a clean table.
	testutil.InsertSnapshot(t, db, 2, "2026-06-01 13:00:00", "app", "users", "id", 1, "PRI", "int", "NO")
	testutil.InsertSnapshot(t, db, 2, "2026-06-01 13:00:00", "app", "users", "name", 2, "", "varchar", "YES")
	baseDir := t.TempDir()
	writeReconstructBaseline(t, baseDir, "app", "users", time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC), "1", "alice")

	cs := reconstructSession(t, db, dbName)
	res := callReconstructTool(t, cs, map[string]any{
		"schema": "app", "table": "users", "pk": "1",
		"at": "2026-06-01 12:30:00", "baseline_dir": baseDir, "allow_gaps": true,
	})
	text := resultText(res)
	if !res.IsError || !strings.Contains(text, "server extension defines") || !strings.Contains(text, "column u is vsql_uuid.uuid") {
		t.Errorf("reconstruct of a row 0.168 stored = %q (error=%v), want the extension-type refusal", text, res.IsError)
	}
}

// #3467 through MCP: a table capture left out after an ALTER TABLE added such
// a column is refused, not answered with the state from before the ALTER.
func TestIntegrationReconstructToolLeftOutNow_3467(t *testing.T) {
	db, dbName := testutil.CreateTestDB(t)
	testutil.InitIndexTables(t, db)
	testutil.InsertSnapshot(t, db, 1, "2026-06-01 00:00:00", "app", "users", "id", 1, "PRI", "int", "NO")
	testutil.InsertSnapshot(t, db, 1, "2026-06-01 00:00:00", "app", "users", "name", 2, "", "varchar", "YES")
	testutil.InsertEvent(t, db, "bin.000001", 4, 40, "2026-06-01 12:00:00", nil, "app", "users", 2, "1",
		[]byte(`["name"]`), []byte(`{"id":1,"name":"alice"}`), []byte(`{"id":1,"name":"ana"}`))
	testutil.MustExec(t, db, "UPDATE binlog_events SET schema_version = 1")
	// The session loads the schema before the ALTER, as a running one has.
	cs := reconstructSession(t, db, dbName)
	testutil.InsertSnapshot(t, db, 2, "2026-06-01 13:00:00", "app", "other", "id", 1, "PRI", "int", "NO")
	testutil.MustExec(t, db, metadata.DDLSnapshotExclusions)
	testutil.MustExec(t, db, "INSERT INTO snapshot_exclusions (snapshot_id, schema_name, table_name, reason) VALUES (2, 'app', 'users', 'extension type: column u is vsql_uuid.uuid')")
	baseDir := t.TempDir()
	writeReconstructBaseline(t, baseDir, "app", "users", time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC), "1", "alice")
	res := callReconstructTool(t, cs, map[string]any{
		"schema": "app", "table": "users", "pk": "1",
		"at": "2026-06-01 14:00:00", "baseline_dir": baseDir, "allow_gaps": true,
	})
	if text := resultText(res); !res.IsError || !strings.Contains(text, "column u is vsql_uuid.uuid") {
		t.Errorf("reconstruct = %q (error=%v), want the extension-type refusal", text, res.IsError)
	}
}
