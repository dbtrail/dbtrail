package reconstruct

import (
	"context"
	"database/sql"
	"time"
)

// ResetPGCutFloors forgets every floor a PostgreSQL fold left (#3553).
func ResetPGCutFloors() { pgCutFloors.reset() }

// PGCutFloorsHeld is how many indexes a PostgreSQL fold left a floor for.
func PGCutFloorsHeld() int {
	pgCutFloors.mu.Lock()
	defer pgCutFloors.mu.Unlock()
	return len(pgCutFloors.m)
}

// PGRunNextNoFloor is where the next fold after a run to at would start
// (until + 1), read by a search from the start of the hour: what a run that
// used a floor must agree with.
func PGRunNextNoFloor(ctx context.Context, db *sql.DB, at time.Time) (uint64, error) {
	run, err := resolvePGRunEnd(ctx, db, at)
	if err != nil {
		return 0, err
	}
	return run.until + 1, nil
}
