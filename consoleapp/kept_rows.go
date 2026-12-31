package consoleapp

import (
	"context"
	"log/slog"

	"github.com/dbtrail/dbtrail/internal/baseline"
)

// The daemon's side of the kept rows (#3935, internal/baseline/kept.go and
// keptsync.go): which cycles keep the rows their window deleted, and when
// the folder and the bucket are made to hold the same files.
//
// Only a server with an S3 destination keeps them. The local snapshots are
// removed by age and go with the machine; the rows a purge deleted are
// wanted for as long as the bucket lasts.

// keepDeletedFlag is the watch option that turns the kept rows on, named
// like its siblings.
const keepDeletedFlag = "baseline-keep-deleted-rows"

// syncKeptRows is baseline.SyncKeptRows behind a seam.
var syncKeptRows = func(ctx context.Context, localRoot, s3URL string) (baseline.KeptSyncResult, error) {
	return baseline.SyncKeptRows(ctx, localRoot, s3URL, "")
}

// commandLineServerID is the request id of the server the daemon's own
// options name (baselineRefreshTargets).
const commandLineServerID = "default"

// keptS3 is the snapshots root in the bucket a cycle's kept rows go to, ""
// for a server with no S3 destination.
func (s *baselineSupervisor) keptS3(req refreshRequest) string {
	switch {
	case req.BaselineS3 != "":
		return req.BaselineS3
	case req.KeptS3 != "":
		return req.KeptS3
	case req.ServerID == commandLineServerID:
		return s.keptS3CommandLine
	}
	return ""
}

// prepareKeptRows says whether this cycle keeps the rows it deletes.
//
// The first cycle of a server in this process brings from the bucket what
// the folder lacks, before any row is kept. A cycle that keeps rows makes
// each key's earlier row go away, and it can only do that for rows that are
// on this machine: on a new volume, or on the machine that took over from
// another, keeping before that would leave a key in the bucket twice. When
// the bucket cannot be read the cycle keeps nothing, and says so: its
// deletes are then missing from the kept rows for good, which a reader can
// see as rows that are absent, never as rows counted twice.
func (s *baselineSupervisor) prepareKeptRows(req refreshRequest) bool {
	if !s.keepDeleted || s.keptS3(req) == "" || req.BaselineDir == "" || req.SourcePostgres {
		return false
	}
	s.mu.Lock()
	synced := s.keptSynced[req.ServerID]
	s.mu.Unlock()
	if synced {
		return true
	}
	res, err := syncKeptRows(s.ctx, req.BaselineDir, s.keptS3(req))
	if err != nil {
		slog.Warn("snapshot refresh: the kept rows in the bucket could not be read, so this update keeps none of the rows it deletes; the next one tries again",
			"server", req.ServerName, "destination", s.keptS3(req), "error", err)
		return false
	}
	if res.Downloaded > 0 || res.Uploaded > 0 || res.Removed > 0 {
		slog.Info("snapshot refresh: kept rows matched with the bucket", "server", req.ServerName,
			"downloaded", res.Downloaded, "uploaded", res.Uploaded, "removed", res.Removed)
	}
	s.mu.Lock()
	if s.keptSynced == nil {
		s.keptSynced = map[string]bool{}
	}
	s.keptSynced[req.ServerID] = true
	s.mu.Unlock()
	return true
}

// sendKeptRows sends the rows a cycle kept to the bucket. Whether the
// snapshot itself was uploaded or held does not matter: a kept row is read
// together with whichever snapshot the reader has, and a row that is in
// both is taken from the table. A failure is a warning: the files stay in
// the folder and the next cycle sends them.
func (s *baselineSupervisor) sendKeptRows(req refreshRequest) {
	if !req.KeepDeletedRows || s.ctx.Err() != nil {
		return
	}
	res, err := syncKeptRows(s.ctx, req.BaselineDir, s.keptS3(req))
	if err != nil {
		slog.Warn("snapshot refresh: the kept rows could not be sent to the bucket; they are on this machine and the next update sends them",
			"server", req.ServerName, "destination", s.keptS3(req), "error", err)
		return
	}
	if res.Uploaded > 0 || res.Removed > 0 {
		slog.Info("snapshot refresh: kept rows sent to the bucket", "server", req.ServerName,
			"uploaded", res.Uploaded, "removed", res.Removed)
	}
}
