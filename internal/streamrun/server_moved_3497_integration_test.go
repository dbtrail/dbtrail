//go:build integration

package streamrun

import (
	"context"
	"errors"
	"testing"
	"time"

	gomysql "github.com/go-mysql-org/go-mysql/mysql"

	"github.com/dbtrail/dbtrail/internal/testutil"
)

// A run whose replication connection reaches another server than the one it
// started on stops at that connection's first event, with nothing of it
// indexed (#3497). One test server cannot be two, so the run is made to expect
// another one: the watch the run builds is the one the connection reports to,
// and the parser asks it before the first event.
func TestOneRun_aConnectionToAnotherServerStopsBeforeIndexing(t *testing.T) {
	sourceDB, sourceName := testutil.CreateTestDB(t)
	indexDB, indexName := testutil.CreateTestDB(t)
	testutil.InitIndexTables(t, indexDB)
	testutil.MustExec(t, sourceDB, "CREATE TABLE orders (id INT PRIMARY KEY, v INT)")

	prev := runServerWatch
	t.Cleanup(func() { runServerWatch = prev })
	const other = "00000000-0000-0000-0000-0000000034a7"
	runServerWatch = func(_, flavor string) *serverWatch { return newServerWatch(other, flavor) }

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- oneRun(ctx, Config{
			IndexDSN:   testutil.IntegrationDSN(indexName),
			SourceDSN:  testutil.IntegrationDSN(sourceName),
			Flavor:     gomysql.MySQLFlavor,
			ServerID:   99897,
			BatchSize:  1,
			Schemas:    sourceName,
			Checkpoint: 1,
			GapTimeout: 30,
			Format:     "text",
			SSLMode:    "preferred",
			Deps:       testStreamDeps(),
		})
	}()
	// Writes while the run starts: none of them may be indexed.
	for i := range 20 {
		testutil.MustExec(t, sourceDB, "INSERT INTO orders VALUES (?, 1)", i+1)
		select {
		case err := <-done:
			done <- err
		default:
		}
		time.Sleep(20 * time.Millisecond)
	}
	var err error
	select {
	case err = <-done:
	case <-ctx.Done():
		t.Fatal("the run did not stop")
	}
	var moved *SourceServerChangedError
	if !errors.Is(err, ErrSourceServerChanged) || !errors.As(err, &moved) || moved.From != other || moved.To == "" || moved.To == other {
		t.Fatalf("oneRun = %v, want a SourceServerChangedError from %s to the test server", err, other)
	}
	var n int
	if err := indexDB.QueryRow("SELECT COUNT(*) FROM binlog_events").Scan(&n); err != nil {
		t.Fatal(err)
	}
	if n != 0 {
		t.Fatalf("%d rows indexed from a connection that reached another server, want 0", n)
	}
}
