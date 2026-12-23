package streamrun

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/metadata"
	"github.com/dbtrail/dbtrail/internal/parser"
)

// #3757: a cascading key that appears in capture's record after a DDL is said
// then, once; one already known is not said again; a read that fails is said
// and never stops capture, and the key is said after the next read.
func TestCascadeWatch_3757(t *testing.T) {
	var buf bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, nil)))
	t.Cleanup(func() { slog.SetDefault(prev) })

	old := metadata.FKCascadeEdge{Schema: "shop", Table: "lines", Column: "order_id", ReferencedSchema: "shop", ReferencedTable: "orders", DeleteRule: "CASCADE"}
	added := metadata.FKCascadeEdge{Schema: "shop", Table: "items", Column: "id", ReferencedSchema: "shop", ReferencedTable: "orders", DeleteRule: "CASCADE"}
	var edges []metadata.FKCascadeEdge
	var readErr error
	read := func(ctx context.Context, _ *sql.DB, _ int64, _ []string) ([]metadata.FKCascadeEdge, bool, error) {
		// Every read is bounded: the DDL hook holds the parser.
		if dl, ok := ctx.Deadline(); !ok || time.Until(dl) > cascadeWatchTimeout {
			t.Errorf("read without the watch's deadline (ok %v, %v left)", ok, time.Until(dl))
		}
		return edges, len(edges) > 0, readErr
	}
	var newestErr error
	newest := func(context.Context, *sql.DB) (int64, bool, error) { return 1, newestErr == nil, newestErr }
	said := func() int { return strings.Count(buf.String(), "foreign key that cascades, recorded after a DDL") }
	ev := parser.Event{Schema: "shop", Table: "items"}

	edges = []metadata.FKCascadeEdge{old}
	w := newCascadeWatch(nil, nil, read, newest) // startup reads the old key
	w.check(ev, 2)
	if said() != 0 {
		t.Fatalf("a key startup knew was said again:\n%s", buf.String())
	}
	edges = []metadata.FKCascadeEdge{old, added}
	w.check(ev, 2)
	if said() != 1 || !strings.Contains(buf.String(), "child=shop.items") || !strings.Contains(buf.String(), "parent=shop.orders") {
		t.Fatalf("the added key was not said once naming child and parent:\n%s", buf.String())
	}
	w.check(ev, 2)
	if said() != 1 {
		t.Fatalf("the same key was said twice:\n%s", buf.String())
	}

	// Every key dropped (the reader returns none), then one added again:
	// said again.
	edges = nil
	w.check(ev, 2)
	edges = []metadata.FKCascadeEdge{old}
	w.check(ev, 2)
	if said() != 2 {
		t.Fatalf("a key added again after every key was dropped was not said:\n%s", buf.String())
	}
	edges = []metadata.FKCascadeEdge{old, added}
	readErr = errors.New("connection reset")
	w.check(ev, 2)
	if !strings.Contains(buf.String(), "could not read the source's foreign keys") || said() != 2 {
		t.Fatalf("a failed read was not said, or said a key:\n%s", buf.String())
	}
	readErr = nil
	w.check(ev, 2)
	if said() != 3 {
		t.Fatalf("the key was not said after the read came back:\n%s", buf.String())
	}

	// A startup read that failed: the first DDL says every key it finds.
	buf.Reset()
	newestErr = errors.New("index down")
	w = newCascadeWatch(nil, nil, read, newest)
	newestErr = nil
	w.check(ev, 2)
	if said() != 2 {
		t.Fatalf("with no startup record, want both keys said:\n%s", buf.String())
	}

	// A second column of a key between the same tables is its own line.
	buf.Reset()
	other := old
	other.Column = "other_id"
	edges = []metadata.FKCascadeEdge{old, added, other}
	w.check(ev, 3)
	if said() != 1 || !strings.Contains(buf.String(), "column=other_id") {
		t.Fatalf("a second column of a key was not said once:\n%s", buf.String())
	}
}

// An index with no snapshot at startup starts from no key: the first DDL
// that records one says it.
func TestCascadeWatch_noSnapshotAtStartup_3757(t *testing.T) {
	var buf bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, nil)))
	t.Cleanup(func() { slog.SetDefault(prev) })
	edge := metadata.FKCascadeEdge{Schema: "shop", Table: "items", Column: "id", ReferencedSchema: "shop", ReferencedTable: "orders", DeleteRule: "CASCADE"}
	read := func(_ context.Context, _ *sql.DB, id int64, _ []string) ([]metadata.FKCascadeEdge, bool, error) {
		if id != 7 {
			t.Errorf("read snapshot %d, want the DDL's own (7)", id)
		}
		return []metadata.FKCascadeEdge{edge}, true, nil
	}
	none := func(context.Context, *sql.DB) (int64, bool, error) { return 0, false, nil }
	w := newCascadeWatch(nil, nil, read, none)
	if buf.Len() != 0 {
		t.Fatalf("startup with no snapshot logged:\n%s", buf.String())
	}
	w.check(parser.Event{Schema: "shop", Table: "items"}, 7)
	if strings.Count(buf.String(), "recorded after a DDL") != 1 {
		t.Fatalf("want the key said once:\n%s", buf.String())
	}
}
