package consoleapp

import (
	"context"
	"log/slog"

	"github.com/dbtrail/dbtrail/internal/config"
	"github.com/dbtrail/dbtrail/internal/console"
	"github.com/dbtrail/dbtrail/internal/pgstreamrun"
)

// pgSlotCreated records in the server's index that a full read has just made
// the replication slot: over an index that holds history, the slot capture was
// reading is gone, and the loss ends where this one starts (#3469). Before any
// table is read, so the loss ends before the rows of this read.
//
// A failure is said and the read goes on: the capture finds the new slot when
// it attaches and records the loss then (pgstreamrun.recordAttached), only
// with a later end.
func pgSlotCreated(req console.BaselineRequest, floor uint64) {
	if req.IndexDSN == "" {
		return
	}
	db, err := config.Connect(req.IndexDSN)
	if err == nil {
		defer db.Close()
		err = pgstreamrun.RecordSlotCreated(context.Background(), db, req.Slot, floor, slog.Default())
	}
	if err != nil {
		slog.Warn("a full read made the replication slot, and whether capture lost changes before it could not be recorded; capture records it when it attaches to the slot",
			"server", req.ServerID, "error", config.ScrubDSNError(err, req.IndexDSN))
	}
}
