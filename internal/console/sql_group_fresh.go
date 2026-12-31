package console

import (
	"context"
	"fmt"
	"net/http"
	"slices"
	"sync"
	"time"

	"github.com/dbtrail/dbtrail/internal/sqlsandbox"
	"github.com/dbtrail/dbtrail/internal/views"
)

// The newest captured changes over a server group (#3925).
//
// On a port, a server in fresh mode is read with its newest captured changes
// (its tails) over its snapshot. A group's statement there does the same,
// server by server: each server's own tails over its own snapshot, by its own
// switch. The web interface and MCP read snapshots alone for one server, and
// so they do for a group.
//
// The rules of one server hold for each: all the tables the statement reads
// of a server at one instant, or that server's snapshot alone, with the
// reason said in the answer's note; never waited for longer than
// freshTailsWait. The servers are asked at once, so a group waits as long as
// its slowest server. Between servers there is no one instant, with tails or
// without: each server's time is in the note.
//
// A server's own limit on how far behind its answers may be
// (max_behind_source_seconds) refuses the group's statement, naming it: the
// alternative is an answer the server's owner said not to give.

type groupOnPortKey struct{}

// withGroupOnPort marks ctx for a group's statement of a port: servers in
// fresh mode are read with their newest captured changes.
func withGroupOnPort(ctx context.Context) context.Context {
	return context.WithValue(ctx, groupOnPortKey{}, true)
}

func groupOnPort(ctx context.Context) bool {
	v, _ := ctx.Value(groupOnPortKey{}).(bool)
	return v
}

// openGroupTails finds each member's tails, and lets the worker read their
// directories: before the statement runs, as the snapshots' are.
func (s *Server) openGroupTails(ctx context.Context, members *sqlGuests) {
	if !groupOnPort(ctx) {
		return
	}
	for _, m := range members.list {
		if m.bundle == nil || m.bundle.db == nil || !s.tailsOnFor(m.id) {
			continue
		}
		k := s.tailKeeperFor(m.id, m.bundle)
		if k == nil {
			continue
		}
		dir, err := k.ensureDir()
		if err != nil {
			k.note(fmt.Errorf("the tails' directory: %w", err))
			continue
		}
		m.tails = k
		m.copyDirs = append(slices.Clip(m.copyDirs), dir)
	}
}

// groupMemberFresh is one member as a statement reads it.
type groupMemberFresh struct {
	in views.Input
	// through is the instant every table read of it holds the captured
	// changes to, zero when it is read from its snapshot alone.
	through time.Time
	// why says why a server in fresh mode is read from its snapshot alone.
	why string
	// old says a table of it may hold old rows (copyMissesUncaptured).
	old     string
	refusal *sqlRefusal
}

// freshGroup is members with the newest captured changes of tables laid over
// each one's snapshot, where it has them, or the refusal of the first member
// that is further behind than its own limit.
func (s *Server) freshGroup(ctx context.Context, members *sqlGuests, tables []sqlGroupTable, sess sqlsandbox.Session, statement string) (*sqlGuests, *sqlRefusal) {
	if !groupOnPort(ctx) || len(tables) == 0 {
		return members, nil
	}
	got := make([]groupMemberFresh, len(members.list))
	var wg sync.WaitGroup
	for i, m := range members.list {
		wg.Go(func() { got[i] = s.freshMember(ctx, m, tables, sess, statement) })
	}
	wg.Wait()
	out := &sqlGuests{}
	for i, m := range members.list {
		if got[i].refusal != nil {
			return nil, got[i].refusal
		}
		c := *m
		c.in, c.through, c.snapshotOnly, c.oldRows = got[i].in, got[i].through, got[i].why, got[i].old
		out.list = append(out.list, &c)
	}
	return out, nil
}

// freshMember is what runSQLAt does for one server's newest captured changes,
// for one member of a group.
func (s *Server) freshMember(ctx context.Context, m *sqlGuest, tables []sqlGroupTable, sess sqlsandbox.Session, statement string) groupMemberFresh {
	ctx = withTailsFor(ctx, m.id)
	out := groupMemberFresh{in: m.in}
	var read []views.BaselineTable
	for _, t := range m.in.Baselines {
		if slices.Contains(tables, sqlGroupTable{sqlFoldName(t.Schema), sqlFoldName(t.Table)}) {
			read = append(read, t)
		}
	}
	if len(read) == 0 {
		// A table the member lacks: sqlPlanGuests refuses it by name.
		return out
	}
	out.old = s.copyMissesUncaptured(read)
	var throughID uint64
	tailed := false
	if m.tails != nil {
		m.tails.waitUpdateOver(ctx, read, s.sqlLimits.Timeout/2, false)
		var why string
		out.in.Baselines, out.through, throughID, tailed, why = s.statementTailsFresh(ctx, m.tails, m.in.Baselines, read, freshTailsWait)
		if !tailed && why == "" {
			why = s.groupMemberUnsaid(ctx, m, read, sess, statement)
		}
		out.why = why
		if !tailed {
			out.through = time.Time{}
		}
	}
	if limit := s.maxBehindSourceOf(m.id); limit > 0 {
		behind, unknown := s.statementBehindFor(ctx, m.bundle, m.id, m.in, read, out.through, throughID, tailed)
		if unknown != "" || behind > limit {
			out.refusal = &sqlRefusal{http.StatusConflict, fmt.Sprintf("server %s: %s", sqlGuestLabel(m),
				(&sqlBehindRefusal{behind: behind, limit: limit, unknown: unknown}).Error())}
		}
	}
	return out
}

// groupMemberUnsaid is why a member in fresh mode reads its tables without
// their newest changes when statementTailsFresh had no reason, "" when
// nothing is missing: the two ports' own rules (pgTailsUnsaidReason,
// mysqlTailsUnsaidReason).
func (s *Server) groupMemberUnsaid(ctx context.Context, m *sqlGuest, read []views.BaselineTable, sess sqlsandbox.Session, statement string) string {
	holds := func(c context.Context) (bool, error) { return warningIndexHolds.holds(c, m.bundle.db) }
	if sess.PostgresRules {
		why := pgTailsUnsaidReason(ctx, holds, true, read, read, false, statement)
		if why == pgNothingCapturedReason {
			if _, ok := s.pgNothingMissing(ctx, m.bundle, m.tails, read); ok {
				return ""
			}
		}
		return why
	}
	why := mysqlTailsUnsaid(ctx, sess, true, read, read, false, statement)
	if why != "" && s.onlyUnanchoredKeepTails(ctx, m.tails, m.in.Baselines, read) {
		return ""
	}
	why = mysqlTailsUnsaidReason(ctx, holds, why)
	if why == mysqlNothingCapturedReason && s.mysqlNothingMissing(ctx, m.bundle, m.tails, read) {
		return ""
	}
	return why
}

// sqlGroupNote is what an answer over a group carries on a port: the servers
// read, each one's snapshot and newest captured change, and what any of them
// was read without.
func sqlGroupNote(group string, read []sqlGuestRead) string {
	note := "Read from every server of the group " + group + ": " + sqlServersAndTimes(read) +
		". Each server is copied on its own, so this answer is not one instant."
	for _, r := range read {
		name := r.Name
		if name == "" {
			name = r.ID
		}
		if r.snapshotOnly != "" {
			note += " " + name + " was read without its newest captured changes: " + r.snapshotOnly + "."
		}
		if r.oldRows != "" {
			note += " " + name + " may give old rows: " + r.oldRows + "."
		}
	}
	return note
}
