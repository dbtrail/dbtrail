//go:build integration

package serverid_test

import (
	"context"
	"database/sql"
	"testing"

	"github.com/dbtrail/dbtrail/internal/indexer"
	"github.com/dbtrail/dbtrail/internal/serverid"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// #3586: behind a proxy in front of a Galera cluster (Percona XtraDB Cluster),
// a capture restart can land on another node. The address is the same and the
// server_uuid is another, so capture records a change of server. The record
// now says when both servers reported being nodes of one cluster, so readers
// that compare no binary log positions can tell that move from a real change
// of server.

const (
	nodeA    = "3e11fa47-71ca-11e1-9e33-c80aa9429562"
	nodeB    = "4f22ab58-71ca-11e1-9e33-c80aa9429563"
	clusterX = "a1b2c3d4-0000-11ee-8000-000000000001"
	clusterY = "a1b2c3d4-0000-11ee-8000-000000000002"
)

func resolve(t *testing.T, db *sql.DB, uuid, host, cluster string) string {
	t.Helper()
	return resolveC(t, db, uuid, host, cluster, true)
}

// resolveC is resolve with continues as given: whether capture can go on
// reading the new server where it stopped (GTID mode, and the node holds
// every transaction capture recorded).
func resolveC(t *testing.T, db *sql.DB, uuid, host, cluster string, continues bool) string {
	t.Helper()
	id, err := serverid.ResolveServerInCluster(context.Background(), db, uuid, host, 3306, "capture", cluster, continues)
	if err != nil {
		t.Fatalf("resolve %s at %s in %q: %v", uuid, host, cluster, err)
	}
	return id
}

// changes lists the change rows: field, old, new, cluster ("-" for NULL).
func changes(t *testing.T, db *sql.DB) [][4]string {
	t.Helper()
	rows, err := db.Query(`SELECT field_changed, old_value, new_value, COALESCE(cluster_uuid, '-') FROM bintrail_server_changes ORDER BY id`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var out [][4]string
	for rows.Next() {
		var r [4]string
		if err := rows.Scan(&r[0], &r[1], &r[2], &r[3]); err != nil {
			t.Fatal(err)
		}
		out = append(out, r)
	}
	return out
}

func recordCluster(t *testing.T, db *sql.DB, id string) string {
	t.Helper()
	var c sql.NullString
	if err := db.QueryRow(`SELECT cluster_uuid FROM bintrail_servers WHERE bintrail_id = ?`, id).Scan(&c); err != nil {
		t.Fatal(err)
	}
	if !c.Valid {
		return "-"
	}
	return c.String
}

func newIndex(t *testing.T) *sql.DB {
	t.Helper()
	db, _ := testutil.CreateTestDB(t)
	testutil.MustExec(t, db, serverid.DDLBintrailServers)
	testutil.MustExec(t, db, serverid.DDLBintrailServerChanges)
	return db
}

func TestResolveServerInCluster_3586(t *testing.T) {
	testutil.SkipIfNoMySQL(t)

	t.Run("a restart that lands on another node of the same cluster is recorded with the cluster", func(t *testing.T) {
		db := newIndex(t)
		id := resolve(t, db, nodeA, "haproxy", clusterX)
		if got := recordCluster(t, db, id); got != clusterX {
			t.Fatalf("first registration recorded cluster %s, want %s", got, clusterX)
		}
		if got := resolve(t, db, nodeB, "haproxy", clusterX); got != id {
			t.Fatalf("another node behind the same address got a new bintrail_id %s, want %s", got, id)
		}
		want := [][4]string{{"server_uuid", nodeA, nodeB, clusterX}}
		if got := changes(t, db); len(got) != 1 || got[0] != want[0] {
			t.Fatalf("changes %v, want %v", got, want)
		}
	})

	for name, c := range map[string]struct{ before, after string }{
		"another cluster":                            {clusterX, clusterY},
		"the new server is not a cluster node":       {clusterX, ""},
		"the old server was not a cluster node":      {"", clusterX},
		"neither is a cluster node":                  {"", ""},
		"the new server reports the all-zero id":     {clusterX, "00000000-0000-0000-0000-000000000000"},
		"the new server reports something not an id": {clusterX, "not-a-uuid"},
	} {
		t.Run("not one cluster: "+name, func(t *testing.T) {
			db := newIndex(t)
			resolve(t, db, nodeA, "haproxy", c.before)
			resolve(t, db, nodeB, "haproxy", c.after)
			want := [4]string{"server_uuid", nodeA, nodeB, "-"}
			if got := changes(t, db); len(got) != 1 || got[0] != want {
				t.Fatalf("changes %v, want [%v]", got, want)
			}
		})
	}

	t.Run("same cluster, but capture cannot go on reading the new node: no cluster on the change", func(t *testing.T) {
		// A node bootstrapped again from one that was behind keeps the cluster's
		// id and lacks transactions capture recorded; or capture follows
		// positions. The record still names its cluster.
		db := newIndex(t)
		resolve(t, db, nodeA, "haproxy", clusterX)
		id := resolveC(t, db, nodeB, "haproxy", clusterX, false)
		want := [4]string{"server_uuid", nodeA, nodeB, "-"}
		if got := changes(t, db); len(got) != 1 || got[0] != want {
			t.Fatalf("changes %v, want [%v]", got, want)
		}
		if got := recordCluster(t, db, id); got != clusterX {
			t.Fatalf("record's cluster %s, want %s", got, clusterX)
		}
	})

	t.Run("the cluster id is compared in one form: case and spaces do not matter", func(t *testing.T) {
		db := newIndex(t)
		resolve(t, db, nodeA, "haproxy", "  A1B2C3D4-0000-11EE-8000-000000000001 ")
		resolve(t, db, nodeB, "haproxy", clusterX)
		if got := changes(t, db); len(got) != 1 || got[0][3] != clusterX {
			t.Fatalf("changes %v, want one carrying %s", got, clusterX)
		}
	})

	t.Run("a server registered without a cluster gets it when seen again, and its next move is one cluster", func(t *testing.T) {
		// As after an upgrade: the record an older build wrote has none.
		db := newIndex(t)
		id := resolve(t, db, nodeA, "haproxy", "")
		resolve(t, db, nodeA, "haproxy", clusterX)
		if got := changes(t, db); len(got) != 0 {
			t.Fatalf("seeing the same server again recorded changes %v", got)
		}
		if got := recordCluster(t, db, id); got != clusterX {
			t.Fatalf("record's cluster %s, want %s", got, clusterX)
		}
		resolve(t, db, nodeB, "haproxy", clusterX)
		if got := changes(t, db); len(got) != 1 || got[0][3] != clusterX {
			t.Fatalf("changes %v, want one carrying %s", got, clusterX)
		}
	})

	t.Run("a node that left the cluster is recorded as none, and a move from it is not one cluster", func(t *testing.T) {
		db := newIndex(t)
		id := resolve(t, db, nodeA, "haproxy", clusterX)
		resolve(t, db, nodeA, "haproxy", "")
		if got := recordCluster(t, db, id); got != "-" {
			t.Fatalf("record's cluster %s, want none", got)
		}
		resolve(t, db, nodeB, "haproxy", clusterX)
		if got := changes(t, db); len(got) != 1 || got[0][3] != "-" {
			t.Fatalf("changes %v, want one with no cluster", got)
		}
	})

	t.Run("a change of host is never a move within a cluster", func(t *testing.T) {
		db := newIndex(t)
		resolve(t, db, nodeA, "node-1", clusterX)
		resolve(t, db, nodeA, "node-2", clusterX)
		want := [4]string{"host", "node-1", "node-2", "-"}
		if got := changes(t, db); len(got) != 1 || got[0] != want {
			t.Fatalf("changes %v, want [%v]", got, want)
		}
	})

	t.Run("an index whose tables predate the column resolves as before", func(t *testing.T) {
		db := newIndex(t)
		testutil.MustExec(t, db, `ALTER TABLE bintrail_servers DROP COLUMN cluster_uuid`)
		testutil.MustExec(t, db, `ALTER TABLE bintrail_server_changes DROP COLUMN cluster_uuid`)
		id := resolve(t, db, nodeA, "haproxy", clusterX)
		if got := resolve(t, db, nodeB, "haproxy", clusterX); got != id {
			t.Fatalf("bintrail_id %s, want %s", got, id)
		}
		var n int
		if err := db.QueryRow(`SELECT COUNT(*) FROM bintrail_server_changes WHERE field_changed = 'server_uuid' AND old_value = ? AND new_value = ?`, nodeA, nodeB).Scan(&n); err != nil || n != 1 {
			t.Fatalf("change rows %d (%v), want 1", n, err)
		}
	})

	t.Run("an index whose tables predate the column only on one side records no cluster", func(t *testing.T) {
		db := newIndex(t)
		testutil.MustExec(t, db, `ALTER TABLE bintrail_server_changes DROP COLUMN cluster_uuid`)
		resolve(t, db, nodeA, "haproxy", clusterX)
		resolve(t, db, nodeB, "haproxy", clusterX)
		var n int
		if err := db.QueryRow(`SELECT COUNT(*) FROM bintrail_server_changes`).Scan(&n); err != nil || n != 1 {
			t.Fatalf("change rows %d (%v), want 1", n, err)
		}
	})
}

// EnsureSchema adds the column to an index an older build created, and leaves
// one that has it alone.
func TestEnsureSchemaAddsTheClusterColumns_3586(t *testing.T) {
	db, _ := testutil.CreateTestDB(t)
	testutil.InitIndexTables(t, db)
	testutil.MustExec(t, db, `ALTER TABLE bintrail_servers DROP COLUMN cluster_uuid`)
	testutil.MustExec(t, db, `ALTER TABLE bintrail_server_changes DROP COLUMN cluster_uuid`)
	for i := range 2 {
		if err := indexer.EnsureSchema(db); err != nil {
			t.Fatalf("EnsureSchema run %d: %v", i+1, err)
		}
		var n int
		if err := db.QueryRow(`SELECT COUNT(*) FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = DATABASE() AND COLUMN_NAME = 'cluster_uuid'
			AND TABLE_NAME IN ('bintrail_servers', 'bintrail_server_changes')`).Scan(&n); err != nil || n != 2 {
			t.Fatalf("run %d: cluster_uuid on %d tables (%v), want 2", i+1, n, err)
		}
	}
	id := resolve(t, db, nodeA, "haproxy", clusterX)
	if got := recordCluster(t, db, id); got != clusterX {
		t.Fatalf("after the migration the record's cluster is %s, want %s", got, clusterX)
	}
}
