package shim

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/go-mysql-org/go-mysql/mysql"

	"github.com/dbtrail/dbtrail/internal/metadata"
)

// The columns a time-travel statement lists are matched here to the ones the
// table has, before anything is read (#3956). A name that matched nothing
// used to come back as a NULL nobody could tell from a stored one.

// UnknownColumnError is a listed column that no recorded version of the
// table has.
type UnknownColumnError struct {
	Column, Schema, Table string
}

func (e *UnknownColumnError) Error() string {
	return fmt.Sprintf("no recorded version of %s.%s has a column %s", e.Schema, e.Table, e.Column)
}

// matchColumn finds want among names: as written, then in lower case (what
// PostgreSQL reads an unquoted name as), then in any case (MySQL).
func matchColumn(names []string, want string) (string, bool) {
	if slices.Contains(names, want) {
		return want, true
	}
	if low := strings.ToLower(want); slices.Contains(names, low) {
		return low, true
	}
	for _, n := range names {
		if strings.EqualFold(n, want) {
			return n, true
		}
	}
	return "", false
}

// MatchColumns is q with its columns under the names the table has them by,
// or an *UnknownColumnError. The names as the client wrote them are kept for
// the MySQL port's answer, as MySQL does. A column dropped since is found in
// the older snapshots, and its value before the drop is read; a table in no
// snapshot at all is left as it is, for there is nothing to check against.
//
// For a group the names are the first server's that has each one, and a
// column only some servers have is NULL in the rows of the others.
func (h *Handler) MatchColumns(ctx context.Context, q TimeTravelQuery) (TimeTravelQuery, error) {
	if h.group != nil {
		members, _, err := h.GroupMembers(ctx)
		if err != nil {
			return q, err
		}
		q, _, err = GroupMatchColumns(ctx, q, members)
		return q, err
	}
	out, unknown, err := h.matchColumns(ctx, q)
	if err == nil && len(unknown) > 0 {
		err = &UnknownColumnError{Column: unknown[0], Schema: q.Schema, Table: q.Table}
	}
	return out, err
}

func columnNames(tm *metadata.TableMeta) []string {
	names := make([]string, len(tm.Columns))
	for i, c := range tm.Columns {
		names[i] = c.Name
	}
	return names
}

// matchColumns is MatchColumns of one server, with the names that matched
// nothing left as they were and returned.
func (h *Handler) matchColumns(ctx context.Context, q TimeTravelQuery) (out TimeTravelQuery, unknown []string, err error) {
	tm := h.tableMetaFor(q.Schema, q.Table)
	if tm == nil {
		return q, nil, nil
	}
	now := columnNames(tm)
	if q.PKColumn != "" {
		if pk, ok := matchColumn(now, q.PKColumn); ok {
			q.PKColumn = pk
		}
	}
	if q.Columns == nil {
		return q, nil, nil
	}
	cols := slices.Clone(q.Columns)
	var ever []string // every name of every snapshot, read when one is missing
	for i, c := range cols {
		name, ok := matchColumn(now, c)
		if !ok {
			if ever == nil {
				if ever, err = h.columnsEver(ctx, q.Schema, q.Table); err != nil {
					return q, nil, err
				}
			}
			name, ok = matchColumn(ever, c)
		}
		if !ok {
			unknown = append(unknown, c)
			continue
		}
		cols[i] = name
	}
	q.labels, q.Columns = q.Columns, cols
	return q, unknown, nil
}

// columnsEver lists the columns of a table in every schema snapshot kept.
func (h *Handler) columnsEver(ctx context.Context, schema, table string) ([]string, error) {
	names := []string{}
	if h.indexDB == nil {
		return names, nil
	}
	rows, err := h.indexDB.QueryContext(ctx,
		"SELECT DISTINCT column_name FROM schema_snapshots WHERE schema_name = ? AND table_name = ?", schema, table)
	if err != nil {
		return nil, fmt.Errorf("read the columns %s.%s has had: %w", schema, table, err)
	}
	defer rows.Close()
	for rows.Next() {
		var n string
		if err := rows.Scan(&n); err != nil {
			return nil, fmt.Errorf("read the columns %s.%s has had: %w", schema, table, err)
		}
		names = append(names, n)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read the columns %s.%s has had: %w", schema, table, err)
	}
	return names, nil
}

// GroupMatchColumns is MatchColumns over the servers of a group: q for the
// answer, and q as each server is asked it. A column no server has is
// refused.
func GroupMatchColumns(ctx context.Context, q TimeTravelQuery, members []GroupMember) (TimeTravelQuery, []TimeTravelQuery, error) {
	each := make([]TimeTravelQuery, len(members))
	missing := make([][]string, len(members))
	mq := GroupMemberQuery(q)
	err := EachGroupMember(members, func(i int, m GroupMember) error {
		var err error
		if each[i], missing[i], err = m.Handler.matchColumns(ctx, mq); err != nil {
			return fmt.Errorf("server %s: %w", m.Name, err)
		}
		return nil
	})
	if err != nil || mq.Columns == nil {
		return q, each, err
	}
	cols := slices.Clone(q.Columns)
	at := -1 // the column's place in mq, which leaves dbtrail_server out
	for i, c := range q.Columns {
		if strings.EqualFold(c, GroupServerColumn) {
			cols[i] = GroupServerColumn
			continue
		}
		at++
		found := false
		for m := range members {
			if !slices.Contains(missing[m], c) {
				cols[i], found = each[m].Columns[at], true
				break
			}
		}
		if !found {
			return q, nil, &UnknownColumnError{Column: c, Schema: q.Schema, Table: q.Table}
		}
	}
	q.labels, q.Columns = q.Columns, cols
	return q, each, nil
}

// mysqlColumnsError is err for a MySQL client: MySQL's own code and words for
// a column that is not there, and where it was looked for.
func mysqlColumnsError(err error) error {
	var unknown *UnknownColumnError
	if errors.As(err, &unknown) {
		return mysql.NewError(mysql.ER_BAD_FIELD_ERROR, fmt.Sprintf("Unknown column '%s' in 'field list': %s", unknown.Column, unknown))
	}
	return err
}

// labelFields puts the names the client wrote on the columns of an answer.
func labelFields(q TimeTravelQuery, fields []*mysql.Field) {
	if len(q.labels) != len(fields) {
		return // SELECT *, or an answer with no row
	}
	for i, l := range q.labels {
		fields[i].Name = []byte(l)
	}
}
