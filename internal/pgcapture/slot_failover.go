package pgcapture

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5/pgconn"
)

// createPermanentSlot creates the slot a capture reads from, on the
// replication connection conn. It is a failover slot, one PostgreSQL 17 and
// later copies to the standbys, where that is safe (failoverSlotSafe), and
// otherwise the slot it has always been.
func createPermanentSlot(ctx context.Context, conn *pgconn.PgConn, slot string, logger *slog.Logger) (pglogrepl.CreateReplicationSlotResult, error) {
	safe, err := failoverSlotSafe(ctx, conn)
	if err != nil {
		logger.Warn("pgcapture: could not read whether the server keeps a replication slot through a failover; the slot is created without that", "slot", slot, "error", err)
	}
	if !safe {
		return pglogrepl.CreateReplicationSlot(ctx, conn, slot, "pgoutput", pglogrepl.CreateReplicationSlotOptions{Mode: pglogrepl.LogicalReplication})
	}
	res, err := pglogrepl.ParseCreateReplicationSlot(conn.Exec(ctx, "CREATE_REPLICATION_SLOT "+slot+" LOGICAL pgoutput (FAILOVER true)"))
	if err == nil {
		logger.Info("pgcapture: created a failover slot: the standbys in synchronized_standby_slots that synchronize slots keep a copy of it", "slot", slot)
	}
	return res, err
}

// failoverSlotSafe reports whether a failover slot of this server can be
// trusted after a failover (#3470): synchronized_standby_slots (PostgreSQL 17
// and later) is set, so nothing reaches the capture before those standbys
// have it.
//
// Without it the capture can be ahead of the standby that is promoted. Its
// saved position is then past where the new primary's history starts, and
// PostgreSQL 17 and 18 skip, with no error, every transaction of the new
// primary that commits before that position. A slot that is not a failover
// slot is gone after the failover instead, and that loss is recorded.
//
// Not on a standby, where PostgreSQL refuses to create a failover slot.
func failoverSlotSafe(ctx context.Context, conn *pgconn.PgConn) (bool, error) {
	results, err := conn.Exec(ctx, `SELECT coalesce(btrim(current_setting('synchronized_standby_slots', true)), '') <> '' AND NOT pg_is_in_recovery()`).ReadAll()
	if err != nil {
		return false, err
	}
	if len(results) != 1 || len(results[0].Rows) != 1 || len(results[0].Rows[0]) != 1 {
		return false, fmt.Errorf("pgcapture: unexpected answer when reading synchronized_standby_slots")
	}
	return string(results[0].Rows[0][0]) == "t", nil
}
