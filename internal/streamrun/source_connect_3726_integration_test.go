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
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"

	"github.com/dbtrail/dbtrail/internal/testutil"
)

func TestOne_marksOnlyTheSourcesRefusal(t *testing.T) {
	indexDB, indexName := testutil.CreateTestDB(t)
	testutil.InitIndexTables(t, indexDB)
	_, sourceName := testutil.CreateTestDB(t)
	good := testutil.BaseDSN()
	at := strings.LastIndexByte(good, '@')
	colon := strings.IndexByte(good[:max(at, 0)], ':')
	if at < 0 || colon < 0 {
		t.Fatalf("test DSN %q has no user:password@", good)
	}
	bad := good[:colon] + ":wr0ng-pass" + good[at:]
	run := func(indexDSN, sourceDSN string) error {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		return One(ctx, Config{
			IndexDSN: indexDSN + "/" + indexName + "?parseTime=true", SourceDSN: sourceDSN + "/" + sourceName + "?parseTime=true",
			Flavor: "mysql", ServerID: 99372, BatchSize: 1, Schemas: sourceName,
			Checkpoint: 1, GapTimeout: 30, Format: "text", SSLMode: "preferred", Deps: testStreamDeps(),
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
		err := run(c.index, c.source)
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
	}
}
