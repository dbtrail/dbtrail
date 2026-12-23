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

// cascadeRecord reads capture's record back to the oldest of the reads
// (each one widened by cascadeReadSlack). A zero read is skipped: only a cut
// refused for another reason has one, and it must not widen the read to the
// whole history. ok false: the index cannot say, and the footer check alone
// stands, as before #3757.
func cascadeRecord(ctx context.Context, db *sql.DB, reads ...time.Time) (rec metadata.CascadeRecord, ok bool, err error) {
	var oldest time.Time
	for _, r := range reads {
		if !r.IsZero() && (oldest.IsZero() || r.Before(oldest)) {
			oldest = r
		}
	}
	if oldest.IsZero() {
		return metadata.CascadeRecord{}, false, nil
	}
	return metadata.ReadCascadeRecord(ctx, db, oldest.Add(-cascadeReadSlack))
}

// cascadeRefusal is the refusal for schema.table, last read from the source
// at sourceRead, when the record says it had a cascading key since then, ""
// for any other or when the index cannot say (ok false); the words are the
// footer check's, so both read the same to the person who asked. A key whose
// rules an older build left empty does not match.
func cascadeRefusal(rec metadata.CascadeRecord, ok bool, schema, table string, sourceRead time.Time) string {
	if !ok || !rec.Has(schema, table, sourceRead.Add(-cascadeReadSlack)) {
		return ""
	}
	return fmt.Sprintf("%s.%s has a foreign key that changes its rows when another table changes, with no event of its own", schema, table)
}
