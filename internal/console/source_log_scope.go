package console

import "context"

// SourceLogScopeReader says whether a MySQL server's source writes every
// change to its binary log (#3547): no binlog-do-db or binlog-ignore-db, and
// on a replica, log_replica_updates on. ok false with why when it does not,
// and when that is not known (a source that cannot be read, a MariaDB
// source, no source to ask). An empty index's fresh-mode warning stays
// unless it is ok: with such a filter over a table's database, the source's
// heartbeats keep capture's caught-up stamp fresh while its writes never
// reach the binary log, so the index stays empty for good and the copy ages
// with nothing else to say so.
type SourceLogScopeReader interface {
	SourceLogsEverything(ctx context.Context, e ServerEntry) (ok bool, why string)
}

// sourceLogsEverything is "" when server id's source is known to write every
// change to its binary log, else why not (sourceLogScope).
func (s *Server) sourceLogsEverything(ctx context.Context, id string) string {
	if s.sourceLogScope == nil {
		return "whether the source writes every change to its binary log is not read here"
	}
	var e ServerEntry
	if id == bootServerID {
		// The daemon's own capture: its source is the reader's to find.
		e = ServerEntry{ID: id}
	} else {
		found := false
		if s.cm != nil && s.cm.reg != nil {
			e, found = s.cm.reg.Get(id)
		}
		if !found {
			return "the server is not known"
		}
	}
	ok, why := s.sourceLogScope.SourceLogsEverything(ctx, e)
	switch {
	case ok:
		return ""
	case why == "":
		return "whether the source writes every change to its binary log is not known"
	}
	return why
}

// SourceLogScope is the reader the server was configured with (nil: none),
// for its host's tests that it is wired.
func (s *Server) SourceLogScope() SourceLogScopeReader { return s.sourceLogScope }
