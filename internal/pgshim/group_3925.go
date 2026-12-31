package pgshim

import (
	"context"
	"strconv"

	"github.com/dbtrail/dbtrail/internal/shim"
)

// A connection that reads a server group (Binding.Group, #3925).
//
// Several PostgreSQL servers with the same tables, read as one. Nothing is
// forwarded: no one of them could answer for the others. So the copy answers
// every statement, and where the screen would have sent one to the source
// because the copy may answer it otherwise, the client gets the copy's answer
// and a NOTICE that says what in the statement may differ. What the copy is
// known to answer otherwise is refused, as on any connection with no source
// (RewriteForCopyAlone).

// whyCopyAlone says why the copy's answer is the one given on a connection
// that sends nothing to a source, for the notices.
func (s *session) whyCopyAlone() string {
	if s.bound != nil && s.bound.Group != "" {
		return "This connection reads a group of servers, which has no one PostgreSQL to ask, so the copy's answer is the one given."
	}
	if s.copyOnly {
		return "The rows deleted since a moment are on the copy only, so its answer is the one given."
	}
	return "This connection sends nothing to your PostgreSQL (no forwarding user, or the server hides tables), so the copy's answer is the one given."
}

// tellGroupMayDiffer sends the notice of a statement of a group's connection,
// or of one only the copy can answer (session.copyOnly),
// that the copy answered and may have answered otherwise than PostgreSQL.
// text is the statement as the copy ran it.
func (s *session) tellGroupMayDiffer(text string) {
	if s.bound == nil || s.bound.Group == "" && !s.copyOnly {
		return
	}
	if why := s.groupMayDiffer(text); why != "" {
		s.notice("PostgreSQL may answer this statement otherwise than DBTrail's copy did (" + why + "). " + s.whyCopyAlone())
	}
}

// groupMayDiffer is the screen of a connection with a source (routeFree,
// screenTyped) asked of what the copy ran: "" when it answers as PostgreSQL
// does.
func (s *session) groupMayDiffer(text string) string {
	text = sinceAsTables(text)
	toks, why := lexSQL(text)
	switch firstWord(toks) {
	case "select", "with":
	default:
		// The copy's own commands.
		return ""
	}
	if why != "" {
		return why
	}
	if s.set.zone.duck != "" {
		return "the session's TimeZone is " + s.set.zone.name + ", and the copy's answers were compared with PostgreSQL's in UTC only"
	}
	types, unread := s.columnTypes(text)
	if unread {
		return "the types of its columns could not be read to tell"
	}
	return screenForCopy(toks, types)
}

// resolveGroupTimeTravel is resolveTimeTravel's read for a group: the row of
// every server that has one at that moment, each under its server's name, in
// the group's order. Any server that cannot answer refuses the statement.
func (s *session) resolveGroupTimeTravel(ctx, stmtCtx context.Context, q shim.TimeTravelQuery) (cols []string, rows [][][]byte, tag string, perr *pgErr) {
	members, _, err := s.h.GroupMembers(ctx)
	if err != nil {
		return nil, nil, "", &pgErr{"55000", err.Error()}
	}
	images := make([]map[string]any, len(members))
	columns := make([][]string, len(members))
	q, each, err := shim.GroupMatchColumns(ctx, q, members)
	if err != nil {
		return nil, nil, "", pgColumnsError(err)
	}
	failed := make([]*pgErr, len(members))
	_ = shim.EachGroupMember(members, func(i int, m shim.GroupMember) error {
		var err error
		if q.Type == shim.TypeSnapshot {
			images[i], err = m.Handler.ResolveSnapshotRow(ctx, each[i])
		} else {
			images[i], err = m.Handler.ResolveFlashbackRow(ctx, each[i])
		}
		if err != nil {
			failed[i] = pgResolveError(err)
			failed[i].msg = "server " + m.Name + ": " + failed[i].msg
			return nil
		}
		columns[i] = m.Handler.ColumnsFor(images[i], each[i])
		return nil
	})
	if perr := stoppedError(stmtCtx); perr != nil {
		return nil, nil, "", perr
	}
	for _, perr := range failed {
		if perr != nil {
			return nil, nil, "", perr
		}
	}
	cols, err = shim.GroupColumns(q, columns)
	if err != nil {
		return nil, nil, "", &pgErr{"0A000", err.Error()}
	}
	rows = [][][]byte{}
	for i, image := range images {
		if image == nil {
			continue // no such row on that server at that moment
		}
		of := shim.GroupImage(image, members[i].Name, cols)
		cells, err := imageCells(of, cols)
		if err != nil {
			s.logger.Error("pgshim: a row as of a moment holds a marker in place of a value; the read was refused",
				"server", members[i].Name, "schema", q.Schema, "table", q.Table, "err", err)
			return nil, nil, "", &pgErr{"XX000", "server " + members[i].Name + ": " + err.Error()}
		}
		rows = append(rows, cells)
	}
	if refusal := s.holdResult(rows); refusal != nil {
		return nil, nil, "", refusal
	}
	s.h.AuditGroupResolve(q, members, len(rows))
	return cols, rows, "SELECT " + strconv.Itoa(len(rows)), nil
}
