package reconstruct

import (
	"context"
	"database/sql"
)

// CutIDsStillName is idsStillName for the MySQL port's tails (#3497): a tail
// read after a snapshot's cut by id (baseline.MetaKeyCutEventID) must know
// that the ids the snapshot recorded still name the events they named, by the
// same rule a refresh reading its window by id asks (eventIDFloorHolds,
// #3527). still is false for an index dropped and created again; gone says
// the mark's event was deleted while older ones remain, a restarted capture's
// cleanup, which indexes it again above the cut.
func CutIDsStillName(ctx context.Context, db *sql.DB, mark *EventMark, cutID uint64) (still, gone bool, err error) {
	return idsStillName(ctx, db, mark, cutID)
}
