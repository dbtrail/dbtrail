package console

import (
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/views"
)

// The views the console EXECUTES carry no COMMENT statements: they run in one
// Exec per statement, where a failing COMMENT would fail the reader's query,
// and nobody reads the descriptions there. Only the download (views_api.go)
// turns them on. Pinned for every request shape those paths build, and for
// sqlViewsFor itself (the SQL panel, the MCP sql tool and the MySQL port).
func TestViewsComments_executedSurfacesHaveNone(t *testing.T) {
	dir := t.TempDir()
	writeBaselineFixture(t, dir, "2026-06-10T12-00-00Z", "shop", "orders.parquet")
	srv := newViewsServer(t, dir, true)

	check := func(name string, in views.Input) {
		t.Helper()
		if in.Comments {
			t.Errorf("%s: Comments is on", name)
		}
		if out := views.Generate(in); strings.Contains(out, "COMMENT ON") {
			t.Errorf("%s: the executed views carry COMMENT statements:\n%s", name, out)
		}
	}
	for name, req := range map[string]viewsRequest{
		"sql tables":  sqlStateTablesRequest,
		"pg copy":     pgCopyRequest,
		"sql session": {PinSnapshot: true, OmitEvents: true, LocalCopy: true, ApplyHidden: true},
		"statement":   {PinSnapshot: true, OmitEvents: true, StateOnly: true, ForStatement: true, LocalCopy: true},
		"with events": {PinSnapshot: true, ForStatement: true, LocalCopy: true, ApplyHidden: true},
	} {
		in, err := srv.buildViewsInput(t.Context(), srv.cm.boot, req)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		check(name, in)
	}
	for _, stmt := range []string{"SELECT * FROM shop.orders", "SELECT * FROM events"} {
		in, _, err := srv.sqlViewsFor(t.Context(), srv.cm.boot, stmt, time.Time{})
		if err != nil {
			t.Fatalf("sqlViewsFor(%s): %v", stmt, err)
		}
		check("sqlViewsFor "+stmt, in)
	}
}
