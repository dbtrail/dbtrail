package reconstruct

import (
	"errors"
	"fmt"

	"github.com/dbtrail/dbtrail/internal/metadata"
)

// resolverLoadError is what a full-table run says when the index's schema
// snapshots could not be loaded (#3566).
//
// metadata.ErrNoSnapshots already names the command that takes one, so it
// is wrapped as it is: the run used to add the same advice after it, and the
// log of every refused snapshot update said it twice.
//
// For a PostgreSQL source that advice is wrong: no command takes a schema
// snapshot of PostgreSQL. Its capture records a table's shape with the first
// change it captures of the table, so an index with none is a capture that
// has seen no write to a published table yet (a new install). The error then
// says so (pgNoShapesYet), and still answers errors.Is(err,
// metadata.ErrNoSnapshots). Since #3610 a full-table run does not refuse
// that case (runResolver goes on with no shapes), so this branch is only what
// a caller that does refuse it says.
//
// Any other failure is a read of the index that failed, not a missing
// snapshot: for MySQL it keeps the advice it always had; for PostgreSQL it
// gets none, there being no command to name.
func resolverLoadError(err error, pgSource bool) error {
	switch {
	case pgSource && errors.Is(err, metadata.ErrNoSnapshots):
		return fmt.Errorf("load schema resolver: %w", pgNoShapesYet{})
	case errors.Is(err, metadata.ErrNoSnapshots), pgSource:
		return fmt.Errorf("load schema resolver: %w", err)
	}
	return fmt.Errorf("load schema resolver: %w; run `bintrail snapshot` first", err)
}

// pgNoShapesYet is metadata.ErrNoSnapshots for a PostgreSQL index.
type pgNoShapesYet struct{}

func (pgNoShapesYet) Error() string {
	return "the index records no table shape yet: PostgreSQL capture records a table's shape with the first change it captures of it, so until something is written to a published table there are no changes to update a snapshot from"
}

func (pgNoShapesYet) Unwrap() error { return metadata.ErrNoSnapshots }
