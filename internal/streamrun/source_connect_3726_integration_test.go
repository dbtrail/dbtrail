//go:build integration

package streamrun

// A refused login fails the run at the source's helper connection, before the
// replication connection, with the SQL driver's error: the same type the index
// connection fails with. Only the source's failure is marked, so the console can
// take a refused source login back and leave a refused index login alone.

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"

	"github.com/dbtrail/dbtrail/internal/testutil"
)

func TestOne_marksOnlyTheSourcesRefusal(t *testing.T) {
	indexDB, indexName := testutil.CreateTestDB(t)
	testutil.InitIndexTables(t, indexDB)
	sourceDB, sourceName := testutil.CreateTestDB(t)
	testutil.MustExec(t, sourceDB, "CREATE TABLE items (id INT PRIMARY KEY)") // a capture needs a table to snapshot
	good := testutil.BaseDSN()
	at := strings.LastIndexByte(good, '@')
	colon := strings.IndexByte(good[:max(at, 0)], ':')
	if at < 0 || colon < 0 {
		t.Fatalf("test DSN %q has no user:password@", good)
	}
	bad := good[:colon] + ":wr0ng-pass" + good[at:]
	var started atomic.Int32
	hooks := &Hooks{OnReplicationStarted: func() { started.Add(1) }}
	run := func(ctx context.Context, indexDSN, sourceDSN string) error {
		return One(ctx, Config{
			IndexDSN: indexDSN + "/" + indexName + "?parseTime=true", SourceDSN: sourceDSN + "/" + sourceName + "?parseTime=true",
			Flavor: "mysql", ServerID: 99372, BatchSize: 1, Schemas: sourceName,
			Checkpoint: 1, GapTimeout: 30, Format: "text", SSLMode: "preferred", Deps: testStreamDeps(), Hooks: hooks,
		})
	}
	for _, c := range []struct {
		name          string
		index, source string
		marked        bool
	}{
		{"the source refuses the login", good, bad, true},
		{"the index refuses the login", bad, good, false},
	} {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		err := run(ctx, c.index, c.source)
		cancel()
		var de *mysql.MySQLError
		if !errors.As(err, &de) || de.Number != 1045 {
			t.Fatalf("%s: err = %v, want the driver's 1045", c.name, err)
		}
		var sc *SourceConnectError
		if got := errors.As(err, &sc); got != c.marked {
			t.Errorf("%s: marked as the source's = %v, want %v (%v)", c.name, got, c.marked, err)
		}
		if c.marked && sc.Error() != sc.Err.Error() {
			t.Errorf("the mark changed the text: %q", sc.Error())
		}
		if n := started.Load(); n != 0 {
			t.Errorf("%s: the replication start was reported %d times", c.name, n)
		}
	}

	// A login both servers accept: the start of the binlog stream is reported,
	// once.
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- run(ctx, good, good) }()
	for started.Load() == 0 {
		select {
		case err := <-done:
			t.Fatalf("the run ended before the replication started: %v", err)
		case <-ctx.Done():
			t.Fatal("the replication start was never reported")
		case <-time.After(20 * time.Millisecond):
		}
	}
	cancel()
	<-done
	if n := started.Load(); n != 1 {
		t.Errorf("the replication start was reported %d times, want once", n)
	}
}
