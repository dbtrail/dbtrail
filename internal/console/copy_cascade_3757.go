package console

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	"github.com/dbtrail/dbtrail/internal/metadata"
)

// A snapshot update carries a table's CREATE TABLE forward, and an ALTER
// TABLE that adds a foreign key changes no column, so the definition a copy's
// footer holds can lack a cascading key the source had after the copy's rows
// were last read (#3757). The footer check (cascadingForeignKey) alone then
// lets the copy answer a child table whose rows the source changed with no
// event of their own. Capture records the source's foreign keys at every DDL
// it reads (the schema snapshot each schema_changes row names): that record
// is asked too.

// cascadeReadSlack widens the window before the copy's last read of the
// source. The read's instant is the reading host's clock and a DDL's is the
// source's; a key recorded a little before the read is in the copy's own
// definition anyway, so a wider window only refuses a table that dropped its
// key just before the read.
const cascadeReadSlack = time.Hour

// cascadeRefusal is the refusal for schema.table when a DDL capture read
// after its rows were last read from the source (sourceRead) recorded a
// cascading foreign key of the table, "" for any other; the words are the
// footer check's, so both read the same to the person who asked. An index
// that cannot say (an fk_constraints or schema_changes older than this
// record) gives "": the footer check alone, as before #3757. A key whose
// rules an older build left empty does not match.
func cascadeRefusal(ctx context.Context, db *sql.DB, schema, table string, sourceRead time.Time) (string, error) {
	found, known, err := metadata.CascadeRecordedSince(ctx, db, schema, table, sourceRead.Add(-cascadeReadSlack))
	if err != nil || !known || !found {
		return "", err
	}
	return fmt.Sprintf("%s.%s has a foreign key that changes its rows when another table changes, with no event of its own", schema, table), nil
}
