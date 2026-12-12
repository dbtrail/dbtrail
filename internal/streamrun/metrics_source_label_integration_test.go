//go:build integration

package streamrun

import (
	"context"
	"database/sql"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	gomysql "github.com/go-mysql-org/go-mysql/mysql"

	"github.com/dbtrail/dbtrail/internal/testutil"
)

// OnMetricsSource gives the label the run's series carry. With no
// MetricsSource and a server identity that could not be resolved, the series
// go under "default" (observe.ForSource), and so must the hook's label: a
// status line keyed on "" would never be found.
func TestIntegrationMetricsSourceLabelWithoutIdentity(t *testing.T) {
	indexDB, indexName := testutil.CreateTestDB(t)
	testutil.InitIndexTables(t, indexDB)
	sourceDB, sourceName := testutil.CreateTestDB(t)
	var logBin string
	if err := sourceDB.QueryRow("SELECT @@log_bin").Scan(&logBin); err != nil || logBin != "1" {
		t.Skip("skipping: binary logging not enabled on test MySQL")
	}
	testutil.MustExec(t, sourceDB, "CREATE TABLE t (id INT PRIMARY KEY)")

	deps := testStreamDeps()
	deps.ResolveServerIdentity = func(context.Context, *sql.DB, *sql.DB, string) (string, error) {
		return "", errors.New("identity unavailable in this test")
	}
	var label atomic.Value
	got := make(chan struct{}, 1)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	errCh := make(chan error, 1)
	go func() {
		errCh <- One(ctx, Config{
			IndexDSN: testutil.IntegrationDSN(indexName), SourceDSN: testutil.IntegrationDSN(sourceName),
			Flavor: gomysql.MySQLFlavor, ServerID: 99550, BatchSize: 1, Schemas: sourceName,
			Checkpoint: 1, GapTimeout: 30, Format: "text", SSLMode: "preferred", Deps: deps,
			Hooks: &Hooks{OnMetricsSource: func(l string) {
				label.Store(l)
				select {
				case got <- struct{}{}:
				default:
				}
			}},
		})
	}()
	select {
	case <-got:
	case err := <-errCh:
		t.Fatalf("One ended before it named its label: %v", err)
	case <-time.After(60 * time.Second):
		t.Fatal("OnMetricsSource did not fire")
	}
	cancel()
	<-errCh
	if l, _ := label.Load().(string); l != "default" {
		t.Fatalf("label = %q, want %q, the label observe.ForSource puts on the series", l, "default")
	}
}
