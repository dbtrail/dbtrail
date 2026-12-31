package shim

import (
	"context"
	"errors"
	"slices"
	"sync"
	"time"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/metadata"
	"github.com/dbtrail/dbtrail/internal/query"
	"github.com/dbtrail/dbtrail/internal/reconstruct"
)

// A PostgreSQL table with no captured change yet has no recorded shape: the
// capture records a table's shape with the first change it carries of it. Its
// snapshot's file says the shape as well (baseline.PGRelation), read from the
// catalog in the transaction that read the rows, so until that first change
// time travel takes the columns and the primary key from there (#3958). As
// reconstruct does for the same table when it folds it (runResolver, #3610).
//
// Without this a server nobody has written to refused every read by primary
// key, and with it the read of a whole group.

// fileShapeTTL is how long a table's shape read from its file is kept: as
// long as the recorded shapes are, so that the first change's own shape takes
// its place as soon as it is seen.
const fileShapeTTL = resolverCacheTTL

// fileShapeCap bounds the tables fileShapes keeps.
const fileShapeCap = 1024

// fileShapes keeps the shapes read from the snapshot's files; a nil table is
// one no file describes.
type fileShapes struct {
	mu   sync.Mutex
	kept map[[2]string]fileShape
}

type fileShape struct {
	table *metadata.TableMeta
	at    time.Time
}

// shapesFor is the recorded shapes of the index, for a read of schema.table:
// with that table's from its snapshot's file when the index has none of it
// and the source is PostgreSQL. A table left out on purpose stays left out.
// The error is the resolver's own, when no file describes the table either.
func (h *Handler) shapesFor(schema, table string) (*metadata.Resolver, error) {
	r, err := h.resolverCache.get(time.Now, resolverCacheTTL, h.resolverFn, h.logger)
	switch {
	case err == nil:
		if _, rerr := r.Resolve(schema, table); rerr == nil {
			return r, nil
		}
		if _, left := r.ExclusionReason(schema, table); left {
			return r, nil
		}
	case !errors.Is(err, metadata.ErrNoSnapshots):
		return nil, err
	}
	tm := h.shapeInFile(schema, table)
	if tm == nil {
		return r, err
	}
	if r == nil {
		r = metadata.NewResolverFromTables(0, nil)
	}
	return r.WithTables(map[string]*metadata.TableMeta{schema + "." + table: tm}), nil
}

// shapeInFile is the shape the newest snapshot's file of schema.table
// records; nil when there is no such file, or it does not say the primary
// key, or the source is not PostgreSQL.
func (h *Handler) shapeInFile(schema, table string) *metadata.TableMeta {
	if h.baselineSource() == "" && h.cfg.FindBaseline == nil {
		return nil
	}
	key := [2]string{schema, table}
	h.fileShapes.mu.Lock()
	kept, ok := h.fileShapes.kept[key]
	h.fileShapes.mu.Unlock()
	if ok && time.Since(kept.at) < fileShapeTTL {
		return kept.table
	}
	if query.SourceFlavor(h.indexDB) != "postgres" {
		return nil
	}
	ctx, cancel := h.queryContext()
	defer cancel()
	tm, err := h.readShapeInFile(ctx, schema, table)
	if err != nil {
		// Not kept: the next read asks again. The caller refuses by the
		// recorded shapes, as if the file said nothing.
		h.logger.Warn("shim: the index has no shape of the table and its snapshot's file could not be read for one",
			"schema", schema, "table", table, "error", err)
		return nil
	}
	h.fileShapes.mu.Lock()
	defer h.fileShapes.mu.Unlock()
	if h.fileShapes.kept == nil || len(h.fileShapes.kept) >= fileShapeCap {
		h.fileShapes.kept = map[[2]string]fileShape{}
	}
	h.fileShapes.kept[key] = fileShape{table: tm, at: time.Now()}
	return tm
}

func (h *Handler) readShapeInFile(ctx context.Context, schema, table string) (*metadata.TableMeta, error) {
	path, _, _, err := h.findBaseline(ctx, schema, table, time.Now().UTC())
	if errors.Is(err, reconstruct.ErrNoBaseline) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	md, err := baseline.ReadParquetMetadataAny(ctx, path)
	if err != nil {
		return nil, err
	}
	rel, ok, err := baseline.ParsePGRelation(md.PGRelation)
	if err != nil || !ok {
		return nil, err
	}
	return shapeOfRelation(schema, table, rel), nil
}

// shapeOfRelation is rel as the resolver holds a table PostgreSQL capture
// recorded: names, places and the key, and no MySQL data type. nil when rel
// names no primary key, which a table without one and a file older than the
// record of it share: neither can be read by a key.
func shapeOfRelation(schema, table string, rel baseline.PGRelation) *metadata.TableMeta {
	if len(rel.PrimaryKey) == 0 {
		return nil
	}
	tm := &metadata.TableMeta{Schema: schema, Table: table}
	for i, c := range rel.Columns {
		pk := slices.Contains(rel.PrimaryKey, c.Name)
		tm.Columns = append(tm.Columns, metadata.ColumnMeta{Name: c.Name, OrdinalPosition: i + 1, IsPK: pk, IsIdentityAlways: c.Identity == "a"})
		if pk {
			tm.PKColumns = append(tm.PKColumns, c.Name)
		}
	}
	if len(tm.PKColumns) != len(rel.PrimaryKey) {
		return nil // a key on a generated column, which the file does not hold
	}
	return tm
}
