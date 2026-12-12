package reconstruct

import (
	"database/sql"
	"errors"
	"log/slog"
	"sync"

	"github.com/dbtrail/dbtrail/internal/metadata"
	"github.com/dbtrail/dbtrail/internal/query"
)

// loadRunResolver loads the table shapes a full-table run folds under
// (runResolver says what happens when there are none). indexKey names the
// index (its server's address and database) for the notice said once.
func loadRunResolver(db *sql.DB, flavor string, pgSource bool, indexKey string) (*metadata.Resolver, error) {
	r, err := query.LatestSchemaResolverForFlavor(db, flavor)
	if err == nil {
		return r, nil
	}
	return runResolver(err, pgSource, indexKey)
}

// runResolver is what a full-table run does when the index's table shapes
// could not be loaded (#3610).
//
// For a PostgreSQL source with no shape at all, the run goes on with none
// loaded. PostgreSQL capture records a table's shape with the first change
// it carries of the table, so an index with none is a capture that has seen
// no write to a published table yet: a new install, until its first write.
// That is, for every table, the case a single table with no shape already is
// (pgtable.go): with no change of it, the table is published from the shape
// its own file records; with a change, it is refused as before, since that
// change was captured under a shape no file says. Refusing the whole run
// instead made every scheduled update fail until the first write, and the
// first failure was answered with a full read of the source, the one a day
// that stands in for a failed update.
//
// metadata.ErrNoSnapshots comes only from a read that succeeded and found no
// row; a read that failed is another error, refused as before
// (resolverLoadError), as is every MySQL case.
//
// The notice is said once per index per process (Info: nothing is wrong on a
// new install).
func runResolver(err error, pgSource bool, indexKey string) (*metadata.Resolver, error) {
	if !pgSource || !errors.Is(err, metadata.ErrNoSnapshots) {
		return nil, resolverLoadError(err, pgSource)
	}
	if _, said := pgNoShapesSaid.LoadOrStore(indexKey, struct{}{}); !said {
		slog.Info("the index records no table shape yet: PostgreSQL capture records a table's shape with the first change it captures of it, "+
			"so until something is written to a published table each table's snapshot is updated from the shape its own file records. "+
			"This line is said once",
			"index", indexKey)
	}
	return metadata.NewResolverFromTables(0, map[string]*metadata.TableMeta{}), nil
}

// pgNoShapesSaid holds the indexes runResolver has said the notice for in
// this process.
var pgNoShapesSaid sync.Map

// pgNoShapeTableSaid holds the index and table pairs the "no shape of this
// table" line was said for in this process (noShapeFromFileFirst).
var pgNoShapeTableSaid sync.Map

// noShapeFromFileFirst reports whether this is the first time in this
// process that a table of the index indexKey is published from the shape its
// own file records. A table nothing writes to (a lookup table) is in that
// state for as long as capture runs, and the line said at every update
// repeated every few minutes with nothing new in it.
func noShapeFromFileFirst(indexKey, schema, table string) bool {
	_, said := pgNoShapeTableSaid.LoadOrStore([3]string{indexKey, schema, table}, struct{}{})
	return !said
}
