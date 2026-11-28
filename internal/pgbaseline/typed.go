package pgbaseline

import (
	"os"

	"github.com/dbtrail/dbtrail/internal/baseline"
)

// typedColumnsOf are the columns of t its snapshot file stores as their type
// (#3315; baseline.PGTypedColumns): none when BINTRAIL_PG_TYPED_COPY turns
// it off, which writes every column as text, as before.
func typedColumnsOf(t tableInfo) map[string]string {
	if !typedCopyOn(os.Getenv(baseline.PGTypedDisableEnv)) {
		return nil
	}
	return baseline.PGTypedColumns(baseline.PGRelation{OID: t.OID, Columns: t.Shape, PrimaryKey: t.PrimaryKey})
}

// typedCopyOn reads BINTRAIL_PG_TYPED_COPY: baseline.PGTypedCopyOn, which a
// fold reads too.
func typedCopyOn(raw string) bool { return baseline.PGTypedCopyOn(raw) }
