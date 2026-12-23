package console

import (
	"context"
	"database/sql"
	"fmt"
	"strings"

	"github.com/dbtrail/dbtrail/internal/metadata"
)

// A snapshot update carries a table's CREATE TABLE forward, and an ALTER
// TABLE that adds a foreign key changes no column, so the definition a copy's
// footer holds can lack a cascading key the source has now (#3757). The
// footer check (cascadingForeignKey) alone then lets the copy answer a child
// table whose rows the source changes with no event of their own. Capture
// records the source's foreign keys, with their rules, in fk_constraints at
// every schema snapshot it takes, and it takes one at every DDL: that record
// is asked too.

// cascadingChildren is the set of tables capture's record names as the child
// of a cascading foreign key, each schema from its newest schema snapshot,
// keyed by cascadeChildKey. nil: the index cannot say.
type cascadingChildren map[string]bool

// cascadeChildKey folds the name: the index keeps the names as the source
// wrote them, and a table answered under another case must not escape the
// check. Folding can refuse a table that could have been answered.
func cascadeChildKey(schema, table string) string {
	return strings.ToLower(schema) + "." + strings.ToLower(table)
}

func (c cascadingChildren) has(schema, table string) bool {
	return c[cascadeChildKey(schema, table)]
}

// cascadeChildrenOf reads the cascading children of the index at db, at
// every ask: two index probes (metadata.NewestCascadeEdges). Not
// remembered, because snapshot ids can commit out of order, and an answer
// remembered under the newest id would stay wrong after an older id
// committed. An index that cannot say (no snapshot, no table, rule columns
// older than cascade recovery) gives nil: the footer check alone, as before
// #3757. A key whose rules an older build left empty does not match.
func cascadeChildrenOf(ctx context.Context, db *sql.DB) (cascadingChildren, error) {
	edges, known, err := metadata.NewestCascadeEdges(ctx, db, nil)
	if err != nil || !known {
		return nil, err
	}
	out := cascadingChildren{}
	for _, e := range edges {
		out[cascadeChildKey(e.Schema, e.Table)] = true
	}
	return out, nil
}

// cascadeRefusal is the refusal for a table capture's record names as the
// child of a cascading foreign key, "" for any other; the words are the
// footer check's, so both read the same to the person who asked.
func cascadeRefusal(c cascadingChildren, schema, table string) string {
	if !c.has(schema, table) {
		return ""
	}
	return fmt.Sprintf("%s.%s has a foreign key that changes its rows when another table changes, with no event of its own", schema, table)
}
