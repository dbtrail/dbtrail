package shim

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/go-mysql-org/go-mysql/mysql"

	"github.com/dbtrail/dbtrail/ext"
)

// Time travel over a group of servers (#3925).
//
// A connection opened on a group reads the past the way it reads the present:
// one statement, every server of the group, and the column dbtrail_server in
// front saying which server each row came from. Nothing new resolves a row:
// the statement is run once per server, by that server's own engine over its
// own index and snapshots, and the rows are put one server after the other.
// That is exact because a time-travel statement holds no aggregate, no join
// and no ORDER BY (Parse): what each server returns is a part of the answer.
//
// Every server answers or the statement is refused, naming the server and
// its reason: a server that hides tables or columns (time travel reads past
// what hides them), one with no such table, a moment outside what one of
// them keeps.
//
// The rows are held in memory, never streamed, so the cap on a whole table
// (FullTableRowCap) holds for the group's rows together.

// GroupServerColumn is the column that says which server of a group a row
// came from, the one SQL on a group's copies adds.
const GroupServerColumn = "dbtrail_server"

// GroupMember is one server of a group: its name, its own engine, and why
// time travel is refused on it now ("" when it is not; nil for never).
type GroupMember struct {
	Name    string
	Handler *Handler
	Refusal func() string
}

// BindTimeTravelGroup makes this handler's time travel read every server
// members returns, asked per statement, so a change of the group governs the
// next one. The handlers it returns are this connection's own.
func (h *Handler) BindTimeTravelGroup(members func(ctx context.Context) ([]GroupMember, error)) {
	h.group = members
}

// GroupRefusedError is a server of the group on which time travel is
// refused, as a gate (BindTimeTravelGate) refuses it on its own connection.
type GroupRefusedError struct{ Reason string }

func (e *GroupRefusedError) Error() string { return e.Reason }

// GroupMembers are the servers a time-travel statement on this connection
// reads; ok is false when the connection is not a group's.
func (h *Handler) GroupMembers(ctx context.Context) (members []GroupMember, ok bool, err error) {
	if h.group == nil {
		return nil, false, nil
	}
	members, err = h.group(ctx)
	if err != nil {
		return nil, true, err
	}
	for _, m := range members {
		if m.Refusal == nil {
			continue
		}
		if why := m.Refusal(); why != "" {
			return nil, true, &GroupRefusedError{Reason: "server " + m.Name + ": " + why}
		}
	}
	return members, true, nil
}

// groupPKColumnCheck is PKColumnCheck of every server of the group, and the
// refusal of a table one of them does not know: its rows would be left out
// with nothing said.
func (h *Handler) groupPKColumnCheck(q TimeTravelQuery) (msg string, reject bool) {
	ctx, cancel := h.queryContext()
	defer cancel()
	members, _, err := h.GroupMembers(ctx)
	if err != nil {
		return err.Error(), true
	}
	for _, m := range members {
		if msg, reject := m.Handler.PKColumnCheck(q); reject {
			return "server " + m.Name + ": " + msg, true
		}
		r, err := m.Handler.resolverCache.get(time.Now, resolverCacheTTL, m.Handler.resolverFn, m.Handler.logger)
		if err != nil {
			return fmt.Sprintf("server %s: which tables it has could not be read (%s), and a group reads a table from every one of its servers", m.Name, err), true
		}
		if _, err := r.Resolve(q.Schema, q.Table); err != nil {
			return fmt.Sprintf("server %s: table %s.%s is not in any indexed snapshot of it, and a group reads a table from every one of its servers",
				m.Name, q.Schema, q.Table), true
		}
	}
	return "", false
}

// groupColumnsFor is ColumnsFor with no row, for a Describe: nil when the
// servers cannot be asked, which the caller says as a table it cannot
// describe.
func (h *Handler) groupColumnsFor(q TimeTravelQuery) []string {
	ctx, cancel := h.queryContext()
	defer cancel()
	members, _, err := h.GroupMembers(ctx)
	if err != nil {
		return nil
	}
	servers := make([][]string, len(members))
	for i, m := range members {
		servers[i] = m.Handler.ColumnsFor(nil, q)
	}
	cols, err := GroupColumns(q, servers)
	if err != nil {
		return nil
	}
	return cols
}

// GroupMemberQuery is q as each server of the group is asked it: without the
// column the group adds, which no server has.
func GroupMemberQuery(q TimeTravelQuery) TimeTravelQuery {
	if q.Columns == nil {
		return q
	}
	cols := slices.DeleteFunc(slices.Clone(q.Columns), func(c string) bool { return strings.EqualFold(c, GroupServerColumn) })
	if len(cols) == 0 {
		cols = nil // only the server was asked for: any row says it
	}
	q.Columns = cols
	return q
}

// GroupColumns are the columns of a group's answer, given each server's: the
// ones the client listed, or dbtrail_server and then every column of any
// server, in the order they are first seen. An error when a server's table
// has a column of that name itself.
func GroupColumns(q TimeTravelQuery, servers [][]string) ([]string, error) {
	if q.Columns != nil {
		return q.Columns, nil
	}
	out := []string{GroupServerColumn}
	seen := map[string]bool{}
	for _, cols := range servers {
		for _, c := range cols {
			k := strings.ToLower(c)
			if k == GroupServerColumn {
				return nil, fmt.Errorf("table %s.%s has a column called %s, the name of the column a group adds to say which server a row came from; the group cannot offer this table",
					q.Schema, q.Table, GroupServerColumn)
			}
			if !seen[k] {
				seen[k] = true
				out = append(out, c)
			}
		}
	}
	return out, nil
}

// EachGroupMember runs f for every server at once and returns the first
// error in the group's order, so the same failure always names the same
// server.
func EachGroupMember(members []GroupMember, f func(i int, m GroupMember) error) error {
	errs := make([]error, len(members))
	var wg sync.WaitGroup
	for i, m := range members {
		wg.Go(func() { errs[i] = f(i, m) })
	}
	wg.Wait()
	for _, err := range errs {
		if err != nil {
			return err
		}
	}
	return nil
}

// runGroupTimeTravel answers q from every server of the group.
func (h *Handler) runGroupTimeTravel(q TimeTravelQuery) (*mysql.Result, error) {
	ctx, cancel := h.queryContext()
	defer cancel()
	members, _, err := h.GroupMembers(ctx)
	if err != nil {
		return nil, groupMembersError(err)
	}
	if msg, reject := h.groupPKColumnCheck(q); reject {
		return nil, mysql.NewError(mysql.ER_PARSE_ERROR, msg)
	}
	_, each, err := GroupMatchColumns(ctx, q, members)
	if err != nil {
		return nil, mysqlColumnsError(err)
	}
	results := make([]*mysql.Result, len(members))
	err = EachGroupMember(members, func(i int, m GroupMember) error {
		m.Handler.BindConnContext(ctx)
		// How a FLOAT is printed for a prepared statement is the connection's.
		m.Handler.buffered = h.buffered
		m.Handler.setWarnings(nil)
		res, err := m.Handler.runTimeTravel(each[i])
		if err != nil {
			return groupMemberError(m.Name, err)
		}
		results[i] = res
		return nil
	})
	if err != nil {
		return nil, err
	}
	var notes []string
	for _, m := range members {
		m.Handler.mu.Lock()
		for _, w := range m.Handler.lastWarnings {
			notes = append(notes, "server "+m.Name+": "+w)
		}
		m.Handler.mu.Unlock()
	}
	res, rows, err := h.mergeGroupResults(q, members, results)
	if err != nil {
		return nil, err
	}
	if len(notes) > 0 {
		h.setWarningsCoded(mysql.ER_UNKNOWN_ERROR, notes)
	}
	h.AuditGroupResolve(q, members, rows)
	return res, nil
}

// AuditGroupResolve is AuditResolve for a statement over a group: one
// record, with the servers read.
func (h *Handler) AuditGroupResolve(q TimeTravelQuery, members []GroupMember, rows int) {
	if !ext.Auditing() {
		return
	}
	names := make([]string, len(members))
	for i, m := range members {
		names[i] = m.Name
	}
	h.recordTimeTravelOf(q, rows, strings.Join(names, ","))
}

// mergeGroupResults puts the servers' rows one after the other under the
// group's columns.
func (h *Handler) mergeGroupResults(q TimeTravelQuery, members []GroupMember, results []*mysql.Result) (*mysql.Result, int, error) {
	type server struct {
		name  string
		at    map[string]int // column, lowercased -> its place
		field []*mysql.Field
		cells [][][]byte
	}
	var servers []server
	var names [][]string
	for i, res := range results {
		if res == nil || res.Resultset == nil || len(res.RowDatas) == 0 {
			continue // no row: emptyResult says no column of the table
		}
		cells, err := textCells(res.Resultset, len(res.Fields))
		if err != nil {
			return nil, 0, fmt.Errorf("server %s: read its rows: %w", members[i].Name, err)
		}
		s := server{name: members[i].Name, at: map[string]int{}, field: res.Fields, cells: cells}
		cols := make([]string, len(res.Fields))
		for c, f := range res.Fields {
			cols[c] = string(f.Name)
			s.at[strings.ToLower(cols[c])] = c
		}
		servers, names = append(servers, s), append(names, cols)
	}
	if len(servers) == 0 {
		return emptyResult(), 0, nil
	}
	cols, err := GroupColumns(q, names)
	if err != nil {
		return nil, 0, mysql.NewError(mysql.ER_NOT_SUPPORTED_YET, err.Error())
	}
	limit := h.cfg.FullTableRowCap
	if limit <= 0 {
		limit = defaultFullTableRowCap
	}
	var rows [][]any
	for _, s := range servers {
		for _, r := range s.cells {
			if q.Limit > 0 && len(rows) == q.Limit {
				break
			}
			if q.PKColumn == "" && len(rows) == limit {
				return nil, 0, mysql.NewError(mysql.ER_TOO_BIG_SELECT, fmt.Sprintf(
					"the servers of the group hold more than %d rows of %s.%s at that moment, the most a group returns; add a LIMIT, or connect to one server",
					limit, q.Schema, q.Table))
			}
			row := make([]any, len(cols))
			for i, c := range cols {
				k := strings.ToLower(c)
				if k == GroupServerColumn {
					row[i] = s.name
				} else if at, ok := s.at[k]; ok && r[at] != nil {
					row[i] = r[at]
				}
			}
			rows = append(rows, row)
		}
	}
	rs, err := mysql.BuildSimpleTextResultset(cols, rows)
	if err != nil {
		return nil, 0, fmt.Errorf("build a group's resultset: %w", err)
	}
	// Each column as its servers declare it, text when they do not agree.
	for i, c := range cols {
		var is *mysql.Field
		agree := true
		for _, s := range servers {
			at, ok := s.at[strings.ToLower(c)]
			if !ok || s.field[at].Type == mysql.MYSQL_TYPE_NULL {
				continue
			}
			f := s.field[at]
			if is != nil && (is.Type != f.Type || is.Charset != f.Charset || is.Flag != f.Flag) {
				agree = false
			}
			is = f
		}
		if is != nil && agree {
			f := *is
			f.Name = []byte(c)
			rs.Fields[i] = &f
		}
	}
	return &mysql.Result{Resultset: rs}, len(rows), nil
}

// groupMembersError is a group whose servers cannot be read, for a MySQL
// client.
func groupMembersError(err error) error {
	var refused *GroupRefusedError
	if errors.As(err, &refused) {
		return mysql.NewError(mysql.ER_SPECIFIC_ACCESS_DENIED_ERROR, refused.Reason)
	}
	return err
}

// groupMemberError is err with the server it came from, under the same code.
func groupMemberError(name string, err error) error {
	var my *mysql.MyError
	if errors.As(err, &my) {
		return mysql.NewError(my.Code, "server "+name+": "+my.Message)
	}
	return fmt.Errorf("server %s: %w", name, err)
}

// runGroupShowTables is SHOW TABLES FROM a virtual schema on a group: the
// tables every server has, the only ones a statement there can read.
func (h *Handler) runGroupShowTables(currentDB, virtualSchema string) (*mysql.Result, error) {
	ctx, cancel := h.queryContext()
	defer cancel()
	members, _, err := h.GroupMembers(ctx)
	if err != nil {
		return nil, groupMembersError(err)
	}
	count := map[string]int{}
	var order []string
	for _, m := range members {
		res, err := m.Handler.runShowTablesFromVirtual(currentDB, virtualSchema)
		if err != nil {
			return nil, groupMemberError(m.Name, err)
		}
		cells, err := textCells(res.Resultset, len(res.Fields))
		if err != nil {
			return nil, groupMemberError(m.Name, err)
		}
		for _, r := range cells {
			t := string(r[0])
			if count[t] == 0 {
				order = append(order, t)
			}
			count[t]++
		}
	}
	var rows [][]any
	for _, t := range order {
		if count[t] == len(members) {
			rows = append(rows, []any{t})
		}
	}
	rs, err := mysql.BuildSimpleTextResultset([]string{"Tables_in_" + virtualSchema}, rows)
	if err != nil {
		return nil, fmt.Errorf("build a group's SHOW TABLES: %w", err)
	}
	return &mysql.Result{Resultset: rs}, nil
}

// GroupImage is a server's row with the column that names the server, under
// the name cols, the answer's columns, writes it with. A column this server
// spells in another case than the answer goes under the answer's name.
func GroupImage(image map[string]any, server string, cols []string) map[string]any {
	out := maps.Clone(image)
	for _, c := range cols {
		if strings.EqualFold(c, GroupServerColumn) {
			out[c] = server
		} else if _, ok := image[c]; !ok {
			for name, v := range image {
				if strings.EqualFold(name, c) {
					out[c] = v
				}
			}
		}
	}
	return out
}
