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
// A PostgreSQL index with no shape at all never reaches this: the run goes
// on with none (runResolver, #3610).
//
// Any other failure is a read of the index that failed, not a missing
// snapshot: for MySQL it keeps the advice it always had; for PostgreSQL it
// gets none, there being no command to name.
func resolverLoadError(err error, pgSource bool) error {
	if errors.Is(err, metadata.ErrNoSnapshots) || pgSource {
		return fmt.Errorf("load schema resolver: %w", err)
	}
	return fmt.Errorf("load schema resolver: %w; run `bintrail snapshot` first", err)
}
