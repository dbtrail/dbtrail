package reconstruct

import (
	"context"
	"database/sql"
	"fmt"
	"log/slog"
	"slices"

	"github.com/dbtrail/dbtrail/internal/metadata"
	"github.com/dbtrail/dbtrail/internal/query"
)

// CheckExtensionTypeRows is the check every surface that folds or shows
// captured rows of one table runs right after reading them (#3467). It
// refuses the rows when any of them was captured under a snapshot that held
// a column of an extension type (its schema_version): only a build before
// #3467 captured such a table, and it stored that column's bytes as broken
// text, so folding or showing such a row gives a wrong value, also after the
// column was dropped. A table left out now has no rows to refuse. Rows with
// no schema version (captured before it was recorded) are not checked, and
// with none to check nothing is read. what is the thing not done.
func CheckExtensionTypeRows(ctx context.Context, db *sql.DB, schema, table string, rows []query.ResultRow, what string) error {
	return checkExtensionTypes(ctx, db, schema, table, rowVersions(schema, table, rows, nil), what)
}

func checkExtensionTypes(ctx context.Context, db *sql.DB, schema, table string, versions []int, what string) error {
	if len(versions) == 0 {
		return nil
	}
	reason, err := metadata.ExtensionColumnsAt(ctx, db, schema, table, versions)
	if err != nil {
		return fmt.Errorf("could not check %s.%s for columns of an extension type: %w", schema, table, err)
	}
	if reason != "" {
		return metadata.ExtensionTypeRefusalError(schema, table, reason, what)
	}
	return nil
}

// rowVersions lists the schema versions of the rows of schema.table not in
// seen, each once, in the order they come.
func rowVersions(schema, table string, rows []query.ResultRow, seen map[uint32]bool) []int {
	var out []int
	for _, r := range rows {
		if r.SchemaVersion == 0 || r.SchemaName != schema || r.TableName != table || seen[r.SchemaVersion] {
			continue
		}
		if v := int(r.SchemaVersion); !slices.Contains(out, v) {
			out = append(out, v)
		}
	}
	return out
}

// extensionRowGuard is CheckExtensionTypeRows across the pages of one fold:
// each schema version is read once.
type extensionRowGuard struct {
	db            *sql.DB
	schema, table string
	seen          map[uint32]bool
}

func (g *extensionRowGuard) check(ctx context.Context, page []query.ResultRow) error {
	versions := rowVersions(g.schema, g.table, page, g.seen)
	if err := checkExtensionTypes(ctx, g.db, g.schema, g.table, versions, "the table is not reconstructed"); err != nil {
		return err
	}
	if g.seen == nil {
		g.seen = make(map[uint32]bool)
	}
	for _, v := range versions {
		g.seen[uint32(v)] = true
	}
	return nil
}

// ErrExtensionType matches the refusals here (errors.Is), as opposed to a
// failure to read the index.
var ErrExtensionType = metadata.ErrExtensionType

// leftOutReport is the report of a table a snapshot update leaves out for a
// column of an extension type (TableReport.LeftOut), and says it once in the
// log with the table and the reason.
func leftOutReport(schema, table, reason string) *TableReport {
	slog.Warn("snapshot update: leaving a table out of the published snapshot; every other table is published as usual",
		"schema", schema, "table", table, "reason", reason)
	return &TableReport{Schema: schema, Table: table, LeftOut: reason}
}
