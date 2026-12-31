package console

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net/http"
	"strings"
	"time"

	"github.com/dbtrail/dbtrail/internal/sqlsandbox"
)

// A server group on the MySQL port (#3925).
//
// The username picks a server there, so it picks a group the same way: a
// client that connects as the group's name reads every server of the group as
// one, as the SQL page does with "Read from" (sql_group.go). The copy answers
// everything on such a connection. There is no one source a statement could
// be sent to, so there is no Engine Routing. Time travel reads every server's
// own index, one by one (Members, shim.BindTimeTravelGroup).
//
// A group is matched only after every server's id, name and login
// (ResolveFlashback), and only for the port's own password: an application
// login opens its server and no other.

// FlashbackGroupTarget is what the port needs to serve a group.
type FlashbackGroupTarget struct {
	// Name is the group's name as saved, whatever case the client wrote.
	Name string
	// SQL runs the connection's statements over the group; nil when this
	// console has no SQL on the copy, and SQLUnavailable says so.
	SQL            *SQLOnGroup
	SQLUnavailable string
	// DefaultSchema is the first server's source database, "" when its
	// connection names none: the tables are the same in every one.
	DefaultSchema string

	s *Server
}

// FlashbackGroupMember is one server of a group as time travel reads it.
type FlashbackGroupMember struct {
	Name string
	FlashbackTarget
}

// ResolveFlashbackGroup is the group a username names, or false.
func (s *Server) ResolveFlashbackGroup(name string) (FlashbackGroupTarget, bool) {
	if name == "" || s.cm == nil || s.cm.reg == nil {
		return FlashbackGroupTarget{}, false
	}
	g, ok := s.cm.reg.Group(name)
	if !ok {
		return FlashbackGroupTarget{}, false
	}
	out := FlashbackGroupTarget{s: s, Name: g.Name, DefaultSchema: s.flashbackDefaultSchema(g.Members[0])}
	if s.sqlRunner == nil {
		out.SQLUnavailable = "SQL on the copy is not enabled on this console"
		return out, true
	}
	out.SQL = &SQLOnGroup{s: s, name: g.Name}
	return out, true
}

// Members are the group's servers as it is now, each opened, or the error
// that names the one that cannot be.
func (t FlashbackGroupTarget) Members(ctx context.Context) ([]FlashbackGroupMember, error) {
	g, ok := t.s.cm.reg.Group(t.Name)
	if !ok {
		return nil, fmt.Errorf("the server group %q was removed", t.Name)
	}
	out := make([]FlashbackGroupMember, 0, len(g.Members))
	for _, id := range g.Members {
		name := t.s.serverName(id)
		tgt, err := t.s.flashbackTargetFor(ctx, id)
		if err != nil {
			return nil, fmt.Errorf("group %q cannot be read whole: server %q cannot be opened: %w", t.Name, name, err)
		}
		out = append(out, FlashbackGroupMember{Name: name, FlashbackTarget: tgt})
	}
	return out, nil
}

// SQLOnGroup runs free SQL over a group for one connection of the port, as
// SQLOnCopy does over a server. The group is read from the registry per
// statement, so a change of its servers governs the next one.
type SQLOnGroup struct {
	s    *Server
	name string
}

// group is the group as it is now, or a refusal once it was removed.
func (q *SQLOnGroup) group() (ServerGroup, error) {
	g, ok := q.s.cm.reg.Group(q.name)
	if !ok {
		return ServerGroup{}, &sqlRefusal{http.StatusNotFound, fmt.Sprintf("the server group %q was removed", q.name)}
	}
	return g, nil
}

// Run runs one statement over the group. See SQLOnCopy.Run for what schema,
// sess and the error are.
func (q *SQLOnGroup) Run(ctx context.Context, statement, schema string, sess sqlsandbox.Session) (sqlsandbox.Result, error) {
	g, err := q.group()
	if err != nil {
		return sqlsandbox.Result{}, sqlPortError(err)
	}
	maxRows := q.s.sqlPortRowCap()
	if sess.ResultToFile {
		maxRows = math.MaxInt32
	}
	// One slot per group, as a server has one, or none.
	user := "group:" + g.Name
	if q.s.sqlPortSharedSlots {
		user = ""
	}
	out, err := q.s.runSQLGroup(withGroupOnPort(ctx), g, func(b *bundle) bool { return b != nil && !b.noArchive }, user, statement, schema, maxRows, &sess)
	if err != nil {
		return sqlsandbox.Result{}, sqlPortError(err)
	}
	if len(out.Read) > 0 {
		out.Result.Note = sqlGroupNote(g.Name, out.Read)
	}
	out.Result.PrintNote = out.PrintNote
	return out.Result, nil
}

// CopyUpdatedAt is not known for a group: each server's copy has its own time.
// Only Engine Routing asks, and a group's connection has none.
func (q *SQLOnGroup) CopyUpdatedAt(context.Context) time.Time { return time.Time{} }

// RowCap is the port's row cap for one statement.
func (q *SQLOnGroup) RowCap() int { return q.s.sqlPortRowCap() }

// Status are the rows of SHOW ROUTER STATUS on a group's connection.
func (q *SQLOnGroup) Status() [][2]string {
	out := [][2]string{{"routing", "off: this connection reads a group of servers, and only their copies answer it"}, {"group", q.name}}
	g, err := q.group()
	if err != nil {
		return append(out, [2]string{"servers", "none: " + err.Error()})
	}
	names := make([]string, len(g.Members))
	for i, id := range g.Members {
		names[i] = q.s.serverName(id)
	}
	return append(out, [2]string{"servers", strings.Join(names, ", ")})
}

// sqlPortError turns the console's own refusals and a worker's failure into
// what a client of the port is shown; the runner's typed errors pass as they
// are.
func sqlPortError(err error) error {
	var werr *sqlsandbox.WorkerError
	var refusal *sqlRefusal
	switch {
	case sqlsandbox.DeclinedValue(err):
		// A value the copy's UNIX_TIMESTAMP or FROM_UNIXTIME (#2493), or
		// its DATE_SUB outside the years 1 to 9999 (#2611), would not
		// answer exactly: the value, not a fault of the copy.
		return &sqlsandbox.ColumnsDifferError{Reason: err.Error()}
	case errors.As(err, &werr):
		slog.Error("console: the SQL worker failed", "error", err, "surface", "flashback port")
		return errors.New(sqlWorkerFailedMessage)
	case errors.As(err, &refusal):
		msg := refusal.Message
		switch msg {
		case sqlCopyNotLocalMessage:
			msg = sqlCopyNotLocalPortMessage
		case sqlEventsInS3Message:
			msg = sqlEventsInS3PortMessage
		}
		return &sqlsandbox.UnavailableError{Reason: msg}
	case errors.Is(err, sqlsandbox.ErrCopyNotLocal):
		return &sqlsandbox.UnavailableError{Reason: sqlCopyNotLocalPortMessage}
	}
	return err
}
