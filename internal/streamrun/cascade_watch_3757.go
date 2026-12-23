package streamrun

import (
	"context"
	"database/sql"
	"log/slog"
	"strings"
	"time"

	"github.com/dbtrail/dbtrail/internal/metadata"
	"github.com/dbtrail/dbtrail/internal/parser"
)

// fkCascadeConsequence is what a cascading foreign key means for capture,
// said at startup (ValidateNoFKCascades) and when a DDL adds one.
const fkCascadeConsequence = "The server changes " +
	"their child rows itself, and MariaDB and MySQL before 9.6 do not write those " +
	"changes to the binary log, so plain `bintrail recover` does not fix the child " +
	"rows. Undo a parent delete or key change with `bintrail recover-cascade`."

// cascadeWatch says, once per column of a foreign key, a cascading key that
// a DDL's schema snapshot records and the snapshot before it did not: a key
// added by an ALTER TABLE while capture runs was said only at the next start
// (#3757). It reads the fk_constraints rows of one snapshot (an index probe),
// within cascadeWatchTimeout, inside the DDL hook that holds the parser: a
// read that fails or runs out of time is said and changes nothing, since
// capture must not stop for a warning.
type cascadeWatch struct {
	indexDB *sql.DB
	schemas []string
	known   map[string]bool // nil: not read yet
	read    cascadeRead
}

// cascadeRead is metadata.CascadeEdgesOfSnapshot.
type cascadeRead func(ctx context.Context, db *sql.DB, id int64, schemas []string) ([]metadata.FKCascadeEdge, bool, error)

// cascadeNewest is metadata.NewestSnapshotID.
type cascadeNewest func(ctx context.Context, db *sql.DB) (int64, bool, error)

// cascadeWatchTimeout bounds one read of the record.
const cascadeWatchTimeout = 10 * time.Second

func (w *cascadeWatch) edges(id int64) ([]metadata.FKCascadeEdge, error) {
	ctx, cancel := context.WithTimeout(context.Background(), cascadeWatchTimeout)
	defer cancel()
	// An index that cannot say (known false) holds no key.
	edges, _, err := w.read(ctx, w.indexDB, id, w.schemas)
	return edges, err
}

// newCascadeWatch starts from the newest snapshot capture finds at startup.
func newCascadeWatch(indexDB *sql.DB, schemas []string, read cascadeRead, newest cascadeNewest) *cascadeWatch {
	w := &cascadeWatch{indexDB: indexDB, schemas: schemas, read: read}
	// What startup already warned about is not said again. A first read that
	// fails leaves known nil, and the first DDL then says every key it finds:
	// a key said twice, never one not said. An index with no snapshot yet
	// starts from no key.
	ctx, cancel := context.WithTimeout(context.Background(), cascadeWatchTimeout)
	id, ok, err := newest(ctx, indexDB)
	cancel()
	if err == nil && !ok {
		w.known = map[string]bool{}
		return w
	}
	var edges []metadata.FKCascadeEdge
	if err == nil {
		edges, err = w.edges(id)
	}
	if err != nil {
		slog.Warn("could not read the source's foreign keys capture recorded; the first DDL reports every cascading key it finds, including those reported at startup",
			"error", err)
		return w
	}
	w.known = cascadeEdgeKeys(edges)
	return w
}

func cascadeEdgeKey(e metadata.FKCascadeEdge) string {
	return strings.ToLower(e.Schema + "." + e.Table + "." + e.Column + ">" + e.ReferencedSchema + "." + e.ReferencedTable)
}

func cascadeEdgeKeys(edges []metadata.FKCascadeEdge) map[string]bool {
	out := make(map[string]bool, len(edges))
	for _, e := range edges {
		out[cascadeEdgeKey(e)] = true
	}
	return out
}

// check runs after a DDL's snapshot was written: it warns about each cascading
// key the new record holds and the last one did not.
func (w *cascadeWatch) check(ev parser.Event, snapshotID int64) {
	edges, err := w.edges(snapshotID)
	if err != nil {
		slog.Warn("could not read the source's foreign keys capture recorded after a DDL; a cascading key it added is reported after the next DDL whose record can be read",
			"schema", ev.Schema, "table", ev.Table, "error", err)
		return
	}
	for _, e := range edges {
		if w.known[cascadeEdgeKey(e)] {
			continue
		}
		slog.Warn("the source has a foreign key that cascades, recorded after a DDL. "+fkCascadeConsequence,
			"child", e.Schema+"."+e.Table, "column", e.Column,
			"parent", e.ReferencedSchema+"."+e.ReferencedTable,
			"on_delete", e.DeleteRule, "on_update", e.UpdateRule,
			"ddl_schema", ev.Schema, "ddl_table", ev.Table, "pos", ev.EndPos)
	}
	w.known = cascadeEdgeKeys(edges)
}
