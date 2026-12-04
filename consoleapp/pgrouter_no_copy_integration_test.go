//go:build integration

package consoleapp

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/console"
)

// Before a server's first snapshot every statement the port would answer says
// that, and the command that takes it.
func TestIntegrationPGRouterBeforeTheFirstSnapshot(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	env := startPGPortFor(t, ctx, nil, pgPortFixture{table: "pgnocopy_t", slot: "pgnocopy_slot", pub: "pgnocopy_pub",
		setup: []string{"CREATE TABLE pgnocopy_t (id int PRIMARY KEY, v text)", "INSERT INTO pgnocopy_t VALUES (1, 'one')"},
		entry: func(e *console.ServerEntry) {
			e.BaselineDir = t.TempDir()
			e.SourceDSN, e.SourceSlot, e.SourcePublication = pgFwdSourceDSN(t), "pgnocopy_slot", "pgnocopy_pub"
		}})
	if _, err := env.owner.SetForwardWithCaptureAccount(env.serverID, true); err != nil {
		t.Fatal(err)
	}
	env.srv.RefreshFollowedFiles()
	c := pgClient(t, ctx, env.portDSN(), nil)
	const says = "error 55000 server \"pgsrv\" has no copy yet: "
	for _, stmt := range []string{
		"SELECT count(*) FROM pgnocopy_t",
		"SELECT v FROM pgnocopy_t WHERE id = 1",
		"SELECT v FROM pgnocopy_t ORDER BY v",
		"SHOW TABLES",
		// psql's \dn
		"SELECT n.nspname AS \"Name\",\n  pg_catalog.pg_get_userbyid(n.nspowner) AS \"Owner\"\nFROM pg_catalog.pg_namespace n\nWHERE n.nspname !~ '^pg_' AND n.nspname <> 'information_schema'\nORDER BY 1;",
	} {
		got := one(ctx, c, stmt)
		t.Logf("%s: %s", stmt, got)
		if !strings.HasPrefix(got, says) || !strings.Contains(got, "`dbtrail snapshot run pgsrv`") || strings.Contains(got, "MySQL") {
			t.Errorf("%s:\n got %s\nwant %s...", stmt, got, says)
		}
	}
}
