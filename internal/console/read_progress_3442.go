package console

import (
	"context"
	"net/http"
)

// ReadProgress is how far a running full read has got (#3442): the line
// `snapshot run`, `snapshot status` and the Snapshots page show, and the
// numbers behind it. It is measured from what the read has written so far,
// never from a new question to the source: the bytes of the dump folder while
// mydumper writes it, and each table file once it is closed. The totals are
// the estimate the read's disk check took before it started.
//
// The daemon replaces the pointer on BaselineStatus at each measurement and
// never changes a ReadProgress it has published, so a copy of the status may
// keep reading the one it holds. Set only while State is "running".
type ReadProgress struct {
	// Step is what the read is doing: "dump" (MySQL and MariaDB: mydumper
	// writes the tables into the working folder), "write" (the copy is
	// written from that folder) or "copy" (PostgreSQL: each table is copied
	// into the snapshot).
	Step string `json:"step"`
	// Tables is how many tables the estimate counted, 0 when it is not known.
	// TablesDone counts the tables whose file is written and closed; a table
	// still being written is not one. Always 0 in the "dump" step, where no
	// table is known to be finished until mydumper ends.
	Tables     int `json:"tables,omitempty"`
	TablesDone int `json:"tables_done"`
	// Bytes is the estimate of what the read reads, 0 when it is not known;
	// BytesDone is how much of it is read: in the "dump" step the size of
	// the dump so far, in the "copy" step the estimated size of the tables
	// copied. Both 0 in the "write" step.
	Bytes     int64 `json:"bytes,omitempty"`
	BytesDone int64 `json:"bytes_done"`
	// Line says all of it in words, with the pace so far and the time left
	// when they can be told.
	Line string `json:"line"`
}

// The values of ReadProgress.Step.
const (
	ReadStepDump  = "dump"
	ReadStepWrite = "write"
	ReadStepCopy  = "copy"
)

// ReadEstimate is what the source reports about the tables a full read of a
// server would read now: the same question, over the same tables, that the
// read's own disk check asks before it starts (#3442). `server add` says it
// before the first snapshot.
type ReadEstimate struct {
	Tables int   `json:"tables"`
	Bytes  int64 `json:"bytes"`
	// Unsized counts tables the source gave no size for; they add nothing
	// to Bytes.
	Unsized int `json:"unsized,omitempty"`
}

// BaselineReadEstimator is the optional half of a BaselineController that
// sizes a server's full read. A controller without it has the route answer
// 404, as a DBTrail older than the route does.
type BaselineReadEstimator interface {
	ReadEstimate(ctx context.Context, req BaselineRequest) (ReadEstimate, error)
}

// handleBaselineEstimate answers GET /api/servers/{id}/baseline/estimate
// with the size of the server's full read. It reads table sizes on the
// source, nothing else, and never starts a read.
func (s *Server) handleBaselineEstimate(w http.ResponseWriter, r *http.Request) {
	// No controller (snapshots not enabled) is no estimator either: 404.
	est, ok := s.baselineCtrl.(BaselineReadEstimator)
	if !ok {
		writeJSONError(w, http.StatusNotFound, "this DBTrail does not size a full read")
		return
	}
	e, ok := s.requireMonitorEntry(w, r.PathValue("id"))
	if !ok {
		return
	}
	if err := baselineTriggerPrecheck(e); err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	got, err := est.ReadEstimate(r.Context(), BaselineRequestFor(e))
	if err != nil {
		writeJSONError(w, http.StatusBadGateway, "the table sizes could not be read from the source: "+err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"estimate": got})
}
