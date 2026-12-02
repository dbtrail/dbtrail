package reconstruct

import (
	"context"
	"fmt"
	"log/slog"
	"path/filepath"
	"time"
)

// PGNoKeyNotCovered is TableReport.NotCovered for a PostgreSQL table with no
// primary key, published as its file was (#3420).
const PGNoKeyNotCovered = "it has no primary key, so the changes captured since it was last read cannot be laid over its rows; " +
	"a new full read of the source brings it up to date"

// pgCarryNoKey publishes a PostgreSQL table with no primary key as its file
// left it, the way a table whose changes capture dropped is (PGNotCovered),
// and ok false when it cannot be: the caller then refuses as before.
//
// Its changes name no row, so they cannot be laid over the file. Refusing it
// refused the whole update (#3420): no table of the server was published,
// and the full read taken in its place met the same table at the next update.
// Published as it is, the file stays what it was, true as of its read, the
// others are brought up to date, and the report says the table was not.
//
// Only where a file can be published as it is (Parquet out of a local
// folder, with carrying on, a file that records its own bound); elsewhere
// the table is refused, as before.
func pgCarryNoKey(ctx context.Context, cfg FullTableConfig, p pgTableInput, rep *TableReport, start time.Time) (*TableReport, bool, error) {
	if !carryForwardEligible(cfg.CarryForwardUnchanged, cfg.OutputFormat, p.baselinePath, 0, nil) || p.bmeta.PGDeltaSince == "" {
		return nil, false, nil
	}
	linked, delta, err := pgCarryForward(ctx, p.baselinePath, cfg.snapshotDir, p.schema, p.table, p.chainFault)
	if err != nil {
		return nil, false, fmt.Errorf("carry %s.%s forward as its last read left it: %w", p.schema, p.table, err)
	}
	rep.PG, rep.CarriedForward, rep.CarriedByLink = true, true, linked
	rep.NotCovered = PGNoKeyNotCovered
	rep.Files = append([]string{filepath.Join(p.schema, p.table+".parquet")}, delta...)
	rep.Duration = time.Since(start)
	slog.Warn("table published as its last read left it, not brought up to date: it has no primary key, so its captured changes cannot be laid over it; "+
		"a new full read of the source brings it up to date, and a primary key on it lets the updates after that one keep it current",
		"schema", p.schema, "table", p.table, "linked", linked)
	return rep, true, nil
}
