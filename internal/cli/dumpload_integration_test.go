//go:build integration

package cli

import (
	"context"
	"database/sql"
	"os"
	"testing"
)

// loadDumpFiles applies reconstruct's mydumper files to database dbName on
// ONE connection, as `mysql dbName < file` does: USE, then each file. The
// files name no database (#3545), so a USE on one pooled connection followed
// by an Exec on whichever connection the pool hands out next could load them
// into the wrong database, or fail with "No database selected".
func loadDumpFiles(t *testing.T, db *sql.DB, dbName string, paths ...string) {
	t.Helper()
	ctx := context.Background()
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatalf("pin a connection: %v", err)
	}
	defer conn.Close()
	if _, err := conn.ExecContext(ctx, "USE `"+dbName+"`"); err != nil {
		t.Fatalf("USE %s: %v", dbName, err)
	}
	for _, p := range paths {
		b, err := os.ReadFile(p)
		if err != nil {
			t.Fatalf("read dump file: %v", err)
		}
		if _, err := conn.ExecContext(ctx, string(b)); err != nil {
			t.Fatalf("apply %s into %s: %v", p, dbName, err)
		}
	}
}
