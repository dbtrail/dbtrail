//go:build integration

package consoleapp

import (
	"context"
	"fmt"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/console"
	"github.com/dbtrail/dbtrail/internal/sqlcompare"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// sql-compare reads the copy's warnings by their code (#3215): the port's
// cut of a cell (1262) makes a comparison INCONCLUSIVE, and its warning that
// a fresh-mode answer came from the snapshot alone does not. Here capture
// records another schema, so orders cannot have its recent changes laid over
// its snapshot, and every answer of the copy over it carries that warning.
func TestIntegrationSQLCompareCopyNotes_3215(t *testing.T) {
	testutil.SkipIfNoMySQL(t)
	now := time.Now().UTC().Truncate(time.Hour)
	indexDSN := seedFlashbackIndex(t, "alice", now)

	srcDB, srcName := testutil.CreateTestDB(t)
	for _, q := range []string{
		"CREATE TABLE orders (id INT NOT NULL PRIMARY KEY, status VARCHAR(32))",
		"INSERT INTO orders VALUES (1,'live'),(2,'paid')",
	} {
		if _, err := srcDB.Exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	sourceDSN := testutil.IntegrationDSN(srcName)
	baseDir := t.TempDir()
	writeCompareBaseline(t, baseDir, srcName, [][]string{{"1", "live"}, {"2", "paid"}})

	reg, err := console.LoadRegistry(t.TempDir() + "/servers.yaml")
	if err != nil {
		t.Fatal(err)
	}
	ent, err := reg.Add(console.ServerEntry{Name: "srva", DSN: indexDSN, SourceDSN: sourceDSN, BaselineDir: baseDir, Schemas: "myapp"})
	if err != nil {
		t.Fatal(err)
	}
	srv, err := console.New(console.Config{Listen: "127.0.0.1:0", Token: "tok", Registry: reg})
	if err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	served := make(chan struct{})
	go func() { _ = serveFlashback(ctx, srv, ln, flashbackConfig{}); close(served) }()
	defer func() { cancel(); <-served }()
	copyDSN := fmt.Sprintf("%s:tok@tcp(%s)/%s", ent.ID, ln.Addr(), srcName)

	const same = "SELECT id, status FROM orders ORDER BY id"
	// 'live' 300,000 times is 1.2 MB, past the 1 MiB cell cap.
	const cut = "SELECT id, repeat(status, 300000) AS long_status FROM orders WHERE id = 1"
	run := func(t *testing.T, stmt string) sqlcompare.Result {
		t.Helper()
		// The keeper decides orders cannot have a tail on its first update:
		// until then the warning is that its changes are not ready yet.
		limit := time.Now().Add(30 * time.Second)
		for {
			rep, err := sqlcompare.Run(context.Background(), sqlcompare.Options{SourceDSN: sourceDSN, CopyDSN: copyDSN}, []string{stmt})
			if err != nil {
				t.Fatalf("Run: %v", err)
			}
			r := rep.Results[0]
			ready := true
			for _, n := range r.CopyNotes {
				if strings.Contains(n, "not ready yet") {
					ready = false
				}
			}
			if ready || time.Now().After(limit) {
				return r
			}
			time.Sleep(100 * time.Millisecond)
		}
	}

	t.Run("the snapshot's warning is a note, not a cut", func(t *testing.T) {
		r := run(t, same)
		t.Logf("%s %s: %s; copy notes %q", r.Verdict, r.Kind, r.Detail, r.CopyNotes)
		if r.Verdict != sqlcompare.Equal {
			t.Errorf("verdict %s (%s: %s), want EQUAL", r.Verdict, r.Kind, r.Detail)
		}
		if len(r.CopyNotes) != 1 || !strings.Contains(r.CopyNotes[0], "cannot all be laid over the snapshot now") {
			t.Errorf("copy notes %q, want the snapshot's warning", r.CopyNotes)
		}
	})
	t.Run("a cut cell is a cut", func(t *testing.T) {
		r := run(t, cut)
		t.Logf("%s %s: %s; copy notes %q", r.Verdict, r.Kind, r.Detail, r.CopyNotes)
		if r.Verdict != sqlcompare.Inconclusive || r.Kind != "copy_cut" {
			t.Errorf("verdict %s (%s: %s), want INCONCLUSIVE copy_cut", r.Verdict, r.Kind, r.Detail)
		}
	})
}
