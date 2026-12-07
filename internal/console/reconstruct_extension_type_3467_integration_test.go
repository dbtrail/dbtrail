//go:build integration

package console

import (
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/metadata"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// #3467 through the web interface's reconstruct: a row a build before the
// fix stored for a table with a column of an extension type is refused with
// 422 and the reason, while the newest snapshot still holds the column, when
// it leaves the table out, and after the column was dropped (the row was
// captured under snapshot 2). The copy's own snapshot (1) is clean, so only
// the check of the rows read can refuse. A row captured after the drop
// reconstructs.
func TestIntegrationReconstructExtensionType_3467(t *testing.T) {
	db, dbName := testutil.CreateTestDB(t)
	testutil.InitIndexTables(t, db)
	// Snapshot 1, the copy's: the table before the column. Snapshot 2: an
	// earlier build after ALTER TABLE ADD COLUMN u UUID, the row's own.
	testutil.InsertSnapshot(t, db, 1, "2026-06-01 00:00:00", "app", "users", "id", 1, "PRI", "int", "NO")
	testutil.InsertSnapshot(t, db, 1, "2026-06-01 00:00:00", "app", "users", "name", 2, "", "varchar", "YES")
	testutil.InsertSnapshot(t, db, 2, "2026-06-01 06:00:00", "app", "users", "id", 1, "PRI", "int", "NO")
	testutil.InsertSnapshot(t, db, 2, "2026-06-01 06:00:00", "app", "users", "name", 2, "", "varchar", "YES")
	testutil.InsertSnapshot(t, db, 2, "2026-06-01 06:00:00", "app", "users", "u", 3, "", "vsql_uuid.uuid", "YES")
	testutil.InsertEvent(t, db, "bin.000001", 4, 40, "2026-06-01 12:00:00", nil, "app", "users", 2, "1",
		[]byte(`["u"]`), []byte(`{"id":1,"name":"alice","u":null}`), []byte("{\"id\":1,\"name\":\"alice\",\"u\":\"�No�\"}"))
	testutil.MustExec(t, db, "UPDATE binlog_events SET schema_version = 2")
	baseDir := t.TempDir()
	writeBaselineParquet(t, baseDir, "app", "users", time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC), "1", "alice")
	// A server per step: each loads the schema as the index holds it then.
	newServer := func() *Server {
		t.Helper()
		srv, err := New(Config{DB: db, DBName: dbName, Listen: "127.0.0.1:8090", Token: intToken, BaselineDir: baseDir})
		if err != nil {
			t.Fatal(err)
		}
		return srv
	}
	const q = "/api/reconstruct?schema=app&table=users&pk=1&at=2026-06-01%2012:30:00&allow_gaps=true"
	refused := func(step string) {
		t.Helper()
		rec, body := doReq(t, newServer(), "GET", q, "")
		if rec.Code != 422 || !strings.Contains(string(body), "server extension defines") || !strings.Contains(string(body), "column u is vsql_uuid.uuid") {
			t.Errorf("%s: code=%d body=%s, want 422 with the extension-type reason", step, rec.Code, body)
		}
	}
	refused("newest snapshot holds the column")

	testutil.InsertSnapshot(t, db, 3, "2026-06-01 13:00:00", "app", "other", "id", 1, "PRI", "int", "NO")
	testutil.MustExec(t, db, metadata.DDLSnapshotExclusions)
	testutil.MustExec(t, db, "INSERT INTO snapshot_exclusions (snapshot_id, schema_name, table_name, reason) VALUES (3, 'app', 'users', 'extension type: column u is vsql_uuid.uuid')")
	refused("left out")

	testutil.InsertSnapshot(t, db, 4, "2026-06-01 14:00:00", "app", "users", "id", 1, "PRI", "int", "NO")
	testutil.InsertSnapshot(t, db, 4, "2026-06-01 14:00:00", "app", "users", "name", 2, "", "varchar", "YES")
	refused("after DROP COLUMN, a row captured before it")

	// A row captured after the drop, under snapshot 4, reconstructs.
	testutil.MustExec(t, db, "DELETE FROM binlog_events")
	testutil.InsertEvent(t, db, "bin.000001", 40, 80, "2026-06-01 15:00:00", nil, "app", "users", 2, "1",
		[]byte(`["name"]`), []byte(`{"id":1,"name":"alice"}`), []byte(`{"id":1,"name":"ana"}`))
	testutil.MustExec(t, db, "UPDATE binlog_events SET schema_version = 4")
	r := reconstructAt(t, newServer(), "schema=app&table=users&pk=1&at=2026-06-01%2015:30:00&allow_gaps=true")
	if !strings.Contains(mustJSON(t, r), "ana") {
		t.Errorf("a row captured after the drop must reconstruct: %+v", r)
	}
}

// #3467 through the web interface: a table capture left out after an ALTER
// TABLE added such a column is refused, not answered with the state from
// before the ALTER.
func TestIntegrationReconstructLeftOutNow_3467(t *testing.T) {
	db, dbName := testutil.CreateTestDB(t)
	testutil.InitIndexTables(t, db)
	testutil.InsertSnapshot(t, db, 1, "2026-06-01 00:00:00", "app", "users", "id", 1, "PRI", "int", "NO")
	testutil.InsertSnapshot(t, db, 1, "2026-06-01 00:00:00", "app", "users", "name", 2, "", "varchar", "YES")
	testutil.InsertEvent(t, db, "bin.000001", 4, 40, "2026-06-01 12:00:00", nil, "app", "users", 2, "1",
		[]byte(`["name"]`), []byte(`{"id":1,"name":"alice"}`), []byte(`{"id":1,"name":"ana"}`))
	testutil.MustExec(t, db, "UPDATE binlog_events SET schema_version = 1")
	// The server loads the schema before the ALTER, as a running one has.
	baseDir := t.TempDir()
	writeBaselineParquet(t, baseDir, "app", "users", time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC), "1", "alice")
	srv, err := New(Config{DB: db, DBName: dbName, Listen: "127.0.0.1:8090", Token: intToken, BaselineDir: baseDir})
	if err != nil {
		t.Fatal(err)
	}
	testutil.InsertSnapshot(t, db, 2, "2026-06-01 13:00:00", "app", "other", "id", 1, "PRI", "int", "NO")
	testutil.MustExec(t, db, metadata.DDLSnapshotExclusions)
	testutil.MustExec(t, db, "INSERT INTO snapshot_exclusions (snapshot_id, schema_name, table_name, reason) VALUES (2, 'app', 'users', 'extension type: column u is vsql_uuid.uuid')")
	rec, body := doReq(t, srv, "GET", "/api/reconstruct?schema=app&table=users&pk=1&at=2026-06-01%2014:00:00&allow_gaps=true", "")
	if rec.Code != 422 || !strings.Contains(string(body), "column u is vsql_uuid.uuid") {
		t.Errorf("code=%d body=%s, want 422 with the extension-type reason", rec.Code, body)
	}
}
