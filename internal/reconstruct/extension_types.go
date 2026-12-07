package reconstruct

import (
	"context"
	"database/sql"
	"fmt"

	"github.com/dbtrail/dbtrail/internal/metadata"
)

// CheckExtensionTypes refuses to reconstruct a row of a table with a column of
// a type a server extension defines (#3467). Capture leaves such a table out,
// so no change after that is recorded, and a change a build before #3467
// recorded holds the column's bytes as broken text: laid over the snapshot,
// either one is a wrong row. The full-table path refuses the same table
// through the resolver, which leaves it out the same way.
func CheckExtensionTypes(ctx context.Context, db *sql.DB, schema, table string) error {
	reason, err := metadata.ExtensionTypeRefusal(ctx, db, schema, table)
	if err != nil {
		return fmt.Errorf("could not check %s.%s for columns of an extension type: %w", schema, table, err)
	}
	if reason != "" {
		return metadata.ExtensionTypeRefusalError(schema, table, reason, "the row is not reconstructed")
	}
	return nil
}

// ErrExtensionType matches CheckExtensionTypes' refusal (errors.Is), as
// opposed to a failure to read the index.
var ErrExtensionType = metadata.ErrExtensionType
