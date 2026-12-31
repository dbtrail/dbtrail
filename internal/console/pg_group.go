package console

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/dbtrail/dbtrail/internal/sqlsandbox"
)

// What the PostgreSQL port reads of a server group besides its rows (#3925):
// the shape of its tables, the stamp of its snapshots and the tables capture
// does not keep whole. Each is every server's own answer (SQLOnCopy), put
// together. The rows themselves come from SQLOnGroup.Run, as on the MySQL
// port.

// pgGroupMember is one server of a group and its copy.
type pgGroupMember struct {
	name string
	sql  *SQLOnCopy
}

// pgGroupError is a server of the group that could not be asked. closed: it
// could not be opened, which is for the client to know as it is.
type pgGroupError struct {
	name   string
	err    error
	closed bool
}

func (e *pgGroupError) Error() string { return "server " + e.name + ": " + e.err.Error() }
func (e *pgGroupError) Unwrap() error { return e.err }

// pgMembers are the group's servers as it is now, each opened, or the error
// that names the first one that cannot be read.
func (q *SQLOnGroup) pgMembers(ctx context.Context) ([]pgGroupMember, error) {
	g, err := q.group()
	if err != nil {
		return nil, sqlPortError(err)
	}
	out := make([]pgGroupMember, 0, len(g.Members))
	for _, id := range g.Members {
		m := pgGroupMember{name: q.s.serverName(id)}
		b, err := q.s.cm.Resolve(ctx, id)
		if err != nil {
			return nil, &pgGroupError{m.name, err, true}
		}
		var why string
		if m.sql, why = q.s.sqlOnCopyFor(b, id); m.sql == nil {
			return nil, &pgGroupError{m.name, errors.New(why), true}
		}
		out = append(out, m)
	}
	return out, nil
}

// pgStamps joins the servers' stamps, read by of.
func (q *SQLOnGroup) pgStamps(ctx context.Context, of func(*SQLOnCopy, context.Context) (string, error)) (string, error) {
	members, err := q.pgMembers(ctx)
	if err != nil {
		return "", err
	}
	stamps := make([]string, len(members))
	for i, m := range members {
		if stamps[i], err = of(m.sql, ctx); err != nil {
			return "", &pgGroupError{name: m.name, err: err}
		}
	}
	return pgGroupStamp(members, stamps), nil
}

func pgGroupStamp(members []pgGroupMember, stamps []string) string {
	var b strings.Builder
	for i, m := range members {
		fmt.Fprintf(&b, "%q=%q;", m.sql.id, stamps[i])
	}
	return b.String()
}

// PGCopyStamp is SQLOnCopy.PGCopyStamp of every server of the group: it
// changes when any server's snapshot does, or the group's servers.
func (q *SQLOnGroup) PGCopyStamp(ctx context.Context) (string, error) {
	return q.pgStamps(ctx, (*SQLOnCopy).PGCopyStamp)
}

// PGCopyStampFresh is PGCopyStamp read now.
func (q *SQLOnGroup) PGCopyStampFresh(ctx context.Context) (string, error) {
	return q.pgStamps(ctx, (*SQLOnCopy).PGCopyStampFresh)
}

// CopyTablesStamped are the tables every server of the group has, each with
// the shape the servers agree on (pgGroupRelation), and the group's stamp.
func (q *SQLOnGroup) CopyTablesStamped(ctx context.Context) ([]CopyTable, string, error) {
	members, err := q.pgMembers(ctx)
	if err != nil {
		return nil, "", err
	}
	stamps := make([]string, len(members))
	tables := make([][]CopyTable, len(members))
	for i, m := range members {
		if tables[i], stamps[i], err = m.sql.CopyTablesStamped(ctx); err != nil {
			return nil, "", &pgGroupError{name: m.name, err: err}
		}
	}
	return pgGroupTables(tables), pgGroupStamp(members, stamps), nil
}

// PGCopyViewNames are the tables a statement on the group can read: the ones
// every server has.
func (q *SQLOnGroup) PGCopyViewNames(ctx context.Context) ([][2]string, error) {
	members, err := q.pgMembers(ctx)
	if err != nil {
		return nil, err
	}
	var out [][2]string
	for i, m := range members {
		names, err := m.sql.PGCopyViewNames(ctx)
		if err != nil {
			return nil, &pgGroupError{name: m.name, err: err}
		}
		if i == 0 {
			out = names
			continue
		}
		out = slices.DeleteFunc(out, func(n [2]string) bool {
			return !slices.ContainsFunc(names, func(o [2]string) bool {
				return strings.EqualFold(n[0], o[0]) && strings.EqualFold(n[1], o[1])
			})
		})
	}
	return out, nil
}

// PGNoCopyYet is what a client of the PostgreSQL port is told of err, an
// error of reading the group, when it says why the group cannot be read at
// all: it was removed, a server of it cannot be opened, or has no copy; ""
// for any other.
func (q *SQLOnGroup) PGNoCopyYet(err error) string {
	var member *pgGroupError
	var gone *sqlsandbox.UnavailableError
	switch {
	case errors.As(err, &member) && errors.Is(err, errNoViewSources):
		return pgNoCopyYet(member.name)
	case errors.As(err, &member) && member.closed, errors.As(err, &gone):
		return err.Error()
	}
	return ""
}

// PGTablesNotCaptured is SQLOnCopy.PGTablesNotCaptured of every server of
// the group, a table once, each reason with its server's name.
func (q *SQLOnGroup) PGTablesNotCaptured(ctx context.Context) ([]PGTableNotCaptured, error) {
	members, err := q.pgMembers(ctx)
	if err != nil {
		return nil, err
	}
	lost := make([][]PGTableNotCaptured, len(members))
	names := make([]string, len(members))
	for i, m := range members {
		names[i] = m.name
		if lost[i], err = m.sql.PGTablesNotCaptured(ctx); err != nil {
			return nil, &pgGroupError{name: m.name, err: err}
		}
	}
	return pgGroupNotCaptured(names, lost), nil
}

func pgGroupNotCaptured(names []string, servers [][]PGTableNotCaptured) []PGTableNotCaptured {
	var out []PGTableNotCaptured
	for i, lost := range servers {
		for _, t := range lost {
			t.Why = "server " + names[i] + ": " + t.Why
			at := slices.IndexFunc(out, func(o PGTableNotCaptured) bool {
				return strings.EqualFold(o.Schema, t.Schema) && strings.EqualFold(o.Table, t.Table)
			})
			if at < 0 {
				out = append(out, t)
				continue
			}
			o := &out[at]
			o.Why += "; " + t.Why
			o.NoKey = o.NoKey && t.NoKey
			// Two servers' reads are two moments: the oldest is the one to
			// be told of, and one that is not known is older than any.
			if t.SnapshotRead.IsZero() || !o.SnapshotRead.IsZero() && t.SnapshotRead.Before(o.SnapshotRead) {
				o.SnapshotRead = t.SnapshotRead
			}
		}
	}
	return out
}
