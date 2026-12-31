package console

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"regexp"
	"strings"
	"time"

	"github.com/dbtrail/dbtrail/internal/sqlsandbox"
)

// One statement over a server group (#3929).
//
// A group's servers hold the same tables. A statement run on the group names
// tables with two parts, <schema>.<table>, as on one server, and reads each
// as every member's table, one after the other (UNION ALL BY NAME), with one
// more column in front, dbtrail_server, that holds the name of the server
// the row came from.
//
// It is built from what a statement that names other servers already uses
// (sql_guests.go): every member is prepared as a guest, its views are
// generated inside a DuckDB database of its id, and the group's view of a
// table is a view over those. So the rules of a guest hold for a member:
// read from its last snapshot only, its hidden tables and columns left out,
// its files not readable directly when any member has hidden rules, its
// snapshot kept from the cleanup while the statement runs.
//
// What a group adds:
//
//   - Every member answers or the statement is refused, naming the member
//     and why (no snapshot, copy only on S3, archive access off, the table
//     missing there). A total that leaves a shard out reads like a total.
//   - A column must be of one kind of type in every member. DuckDB would
//     otherwise read a DECIMAL beside a VARCHAR as text without a word
//     (measured on 1.5.6), so the statement is refused naming the column and
//     each member's type. Widths may differ inside a kind (INTEGER beside
//     BIGINT, two DECIMALs). A column a member does not have is NULL for its
//     rows.
//   - A table that already has a column called dbtrail_server is refused.
//   - The change history (events) is not offered: it is each server's.

// sqlGroupServerColumn is the column a group's view adds.
const sqlGroupServerColumn = "dbtrail_server"

// sqlGroupCheckMark opens the message of a failed check of the group's
// script, so the worker's error can be told from any other.
const sqlGroupCheckMark = "dbtrail group: "

var sqlGroupCheckFailed = regexp.MustCompile(`(?s)` + regexp.QuoteMeta(sqlGroupCheckMark) + `(.*)$`)

// sqlGroupOutcome is what a statement over a group answered.
type sqlGroupOutcome struct {
	Result sqlsandbox.Result
	// Read are the members, each with the snapshot that answered.
	Read []sqlGuestRead
}

// sqlGroupMembers prepares every member of g as a guest. A member that
// cannot be read keeps its refusal: the statement is refused with it.
func (s *Server) sqlGroupMembers(ctx context.Context, g ServerGroup, allowed func(*bundle) bool) *sqlGuests {
	out := &sqlGuests{}
	for _, id := range g.Members {
		m := &sqlGuest{id: id, aliases: []string{sqlFoldName(id)}}
		if e, ok := s.cm.reg.Get(id); ok {
			m.name = e.Name
		}
		out.list = append(out.list, m)
		s.prepareSQLGuest(ctx, allowed, m)
	}
	return out
}

// runSQLGroup runs one statement over group g. schema is where names of one
// part resolve, "" for none.
func (s *Server) runSQLGroup(ctx context.Context, g ServerGroup, allowed func(*bundle) bool, user, statement, schema string, maxRows int) (sqlGroupOutcome, error) {
	if s.sqlRunner == nil {
		return sqlGroupOutcome{}, &sqlRefusal{http.StatusConflict, "SQL on the copy is not available here"}
	}
	members := s.sqlGroupMembers(ctx, g, allowed)
	for _, m := range members.list {
		if m.refusal != "" {
			// Before the slot: nothing of this statement can run.
			return sqlGroupOutcome{}, &sqlRefusal{http.StatusConflict,
				fmt.Sprintf("group %q cannot be read whole: %s", g.Name, m.refusal)}
		}
	}
	// One family per installation, so every member reads under the same
	// rules; the first member's say which.
	var sess sqlsandbox.Session
	if b, err := s.cm.Resolve(ctx, g.Members[0]); err == nil {
		sess = s.sqlCopySession(b)
	}
	slot, _, err := reserveSQLSlot(ctx, s.sqlRunner, user)
	if err != nil {
		return sqlGroupOutcome{}, err
	}
	defer slot.Release()
	defer members.pin()()
	memory, _ := s.sqlMemoryNow()

	var refusal *sqlRefusal
	var read []sqlGuestRead
	job := sqlsandbox.Job{
		User:          user,
		CopyDirs:      members.copyDirs(),
		NoFileReaders: members.hidden(),
		Spatial:       s.sqlSpatial(sess),
		ViewsFor: func(refs sqlsandbox.Refs) (string, error) {
			script, r, why := sqlGroupScript(g, members, refs, schema, sqlChainLimit(memory), memory)
			if why != nil {
				refusal = why
				return "", why
			}
			read = r
			return script, nil
		},
		SQL:     statement,
		Schema:  schema,
		Session: sess,
		Limits: sqlsandbox.Limits{MaxRows: maxRows, MemoryLimit: memory,
			MaxResultBytes: s.sqlResultMemoryBytes(sess), SpoolMaxBytes: sqlResultFileBytes(sess)},
	}
	res, err := slot.Run(ctx, job)
	if err != nil {
		if refusal != nil {
			return sqlGroupOutcome{}, refusal
		}
		var qerr *sqlsandbox.QueryError
		if errors.As(err, &qerr) {
			if m := sqlGroupCheckFailed.FindStringSubmatch(qerr.Message); qerr.Check && m != nil {
				return sqlGroupOutcome{}, &sqlRefusal{http.StatusUnprocessableEntity, m[1]}
			}
		}
		return sqlGroupOutcome{}, sqlWithMemoryHint(err, memory)
	}
	return sqlGroupOutcome{Result: res, Read: read}, nil
}

// sqlGroupScript is the views script of a statement over a group: for every
// table the statement names, each member's view of it inside the member's
// own database, the checks that the members agree on its columns, and the
// group's view over them.
func sqlGroupScript(g ServerGroup, members *sqlGuests, refs sqlsandbox.Refs, schema string, chainLimit int64, memory string) (string, []sqlGuestRead, *sqlRefusal) {
	if len(refs.Since) > 0 {
		return "", nil, &sqlRefusal{http.StatusUnprocessableEntity, sqlGroupNoSince}
	}
	type table struct{ schema, name string }
	var tables []table
	seen := map[table]bool{}
	for _, r := range refs.Tables {
		switch {
		case r.Catalog != "":
			return "", nil, &sqlRefusal{http.StatusUnprocessableEntity, fmt.Sprintf(
				"%s.%s.%s has three parts: on a group, name a table with two, <schema>.<table>; it is read from every server of the group, and the column %s says which",
				r.Catalog, r.Schema, r.Name, sqlGroupServerColumn)}
		case r.Schema == "" && schema == "":
			if sqlFoldName(r.Name) == "events" {
				return "", nil, &sqlRefusal{http.StatusUnprocessableEntity,
					"the change history (events) is each server's own, and a group does not offer it: run the statement on one server"}
			}
			// A name of one part with no schema to look in: a CTE, a table
			// function's alias, or a table DuckDB will say it does not find.
			continue
		}
		t := table{sqlFoldName(r.Schema), sqlFoldName(r.Name)}
		if t.schema == "" {
			t.schema = sqlFoldName(schema)
		}
		if !seen[t] {
			seen[t] = true
			tables = append(tables, t)
		}
	}
	var uses []sqlGuestUse
	for _, m := range members.list {
		u := sqlGuestUse{guest: m, refsByAlias: map[string][]sqlsandbox.TableRef{}}
		for _, t := range tables {
			u.refsByAlias[m.aliases[0]] = append(u.refsByAlias[m.aliases[0]],
				sqlsandbox.TableRef{Catalog: m.aliases[0], Schema: t.schema, Name: t.name})
		}
		if len(tables) > 0 {
			uses = append(uses, u)
		}
	}
	plan, refusal := sqlPlanGuests(uses, sqlMaxGroupMembers, chainLimit, memory)
	if refusal != nil {
		refusal.Message = fmt.Sprintf("group %q cannot be read whole: %s", g.Name, refusal.Message)
		return "", nil, refusal
	}
	if why := sqlHiddenNameRefusal(refs, plan.tables); why != "" {
		return "", nil, &sqlRefusal{http.StatusUnprocessableEntity, why}
	}
	// The members' views first. Then, as the checks that end the script
	// (sqlsandbox.ScriptChecks), each table's checks and its view: what stops
	// there is the statement's own refusal, not a failure of the worker.
	var b, group strings.Builder
	b.WriteString(plan.script)
	madeSchema := map[string]bool{}
	for _, t := range tables {
		// As the first member spells it: the members' names differ at most
		// by case, which the copy does not tell apart.
		schemaName, viewName := t.schema, t.name
		for _, n := range members.list[0].in.ViewNames() {
			if sqlFoldName(n.Schema) == t.schema && sqlFoldName(n.View) == t.name {
				schemaName, viewName = n.Schema, n.View
			}
		}
		if !madeSchema[t.schema] {
			madeSchema[t.schema] = true
			b.WriteString("\nCREATE SCHEMA IF NOT EXISTS " + sqlQuoteIdent(schemaName) + ";\n")
		}
		group.WriteString(sqlGroupChecks(members, schemaName, viewName))
		group.WriteString("CREATE VIEW " + sqlQuoteIdent(schemaName) + "." + sqlQuoteIdent(viewName) + " AS\n")
		for i, m := range members.list {
			if i > 0 {
				group.WriteString("UNION ALL BY NAME\n")
			}
			group.WriteString("SELECT " + sqlQuoteString(sqlGroupMemberName(m)) + " AS " + sqlGroupServerColumn + ", * FROM " +
				sqlQuoteIdent(m.aliases[0]) + "." + sqlQuoteIdent(schemaName) + "." + sqlQuoteIdent(viewName) + "\n")
		}
		group.WriteString(";\n")
	}
	if schema != "" && !madeSchema[sqlFoldName(schema)] {
		b.WriteString("\nCREATE SCHEMA IF NOT EXISTS " + sqlQuoteIdent(schema) + ";\n")
	}
	if group.Len() > 0 {
		b.WriteString(sqlsandbox.ScriptChecks(group.String()))
	}
	read := plan.read
	if len(read) == 0 {
		// A statement that names no table (SELECT 1) read no member.
		read = nil
	}
	return b.String(), read, nil
}

// sqlGroupMemberName is what dbtrail_server holds for a member's rows.
func sqlGroupMemberName(m *sqlGuest) string {
	if m.name != "" {
		return m.name
	}
	return m.id
}

// sqlGroupChecks are the two statements that stop the script, with a message
// that opens with sqlGroupCheckMark, when the members do not agree on a
// table: one of them has a column called dbtrail_server, or a column is not
// of one kind of type in all of them. They read the catalog of the views
// just made (duckdb_columns), so they ask what the copy itself would answer
// with, not what a file's metadata says.
func sqlGroupChecks(members *sqlGuests, schema, view string) string {
	var dbs, label strings.Builder
	for i, m := range members.list {
		if i > 0 {
			dbs.WriteString(", ")
		}
		dbs.WriteString(sqlQuoteString(m.aliases[0]))
		label.WriteString(" WHEN " + sqlQuoteString(m.aliases[0]) + " THEN " + sqlQuoteString(sqlGroupMemberName(m)))
	}
	from := "FROM duckdb_columns() WHERE database_name IN (" + dbs.String() + ") AND schema_name = " +
		sqlQuoteString(schema) + " AND table_name = " + sqlQuoteString(view)
	member := "CASE database_name" + label.String() + " ELSE database_name END"
	table := schema + "." + view
	// Widths differ inside a kind without changing what a value means; a
	// kind beside another (a number beside text, a date beside a number) is
	// what DuckDB would turn into text.
	kind := "CASE WHEN data_type IN ('TINYINT','SMALLINT','INTEGER','BIGINT','HUGEINT','UTINYINT','USMALLINT','UINTEGER','UBIGINT','UHUGEINT') THEN 'whole number'" +
		" WHEN data_type LIKE 'DECIMAL%' THEN 'decimal' WHEN data_type IN ('FLOAT','DOUBLE') THEN 'float' ELSE data_type END"
	return "SELECT CASE WHEN m IS NOT NULL THEN error(m) END FROM (SELECT min(" +
		sqlQuoteString(sqlGroupCheckMark+"table "+table+" has a column called "+sqlGroupServerColumn+" on server ") + " || " + member + " || " +
		sqlQuoteString(", the name of the column a group adds to say which server a row came from; the group cannot offer this table") +
		") AS m " + from + " AND lower(column_name) = " + sqlQuoteString(sqlGroupServerColumn) + ");\n" +
		"SELECT CASE WHEN m IS NOT NULL THEN error(m) END FROM (SELECT min(" +
		sqlQuoteString(sqlGroupCheckMark+"column ") + " || column_name || " +
		sqlQuoteString(" of "+table+" is not of one type in every server of the group (") + " || types || " +
		sqlQuoteString("), and read together its values would become text; the group cannot offer this table until the servers agree") +
		") AS m FROM (SELECT column_name, string_agg(" + member + " || ': ' || data_type, ', ' ORDER BY database_name) AS types, count(DISTINCT " + kind + ") AS kinds " +
		from + " GROUP BY column_name) WHERE kinds > 1);\n"
}

// sqlQuoteString quotes a string literal for DuckDB.
func sqlQuoteString(s string) string { return "'" + strings.ReplaceAll(s, "'", "''") + "'" }

// sqlGroupAges are the oldest and the newest snapshot among the members
// read; both nil when none carries a time.
func sqlGroupAges(read []sqlGuestRead) (oldest, newest *time.Time) {
	for _, r := range read {
		if r.CopyUpdatedAt == nil {
			continue
		}
		if oldest == nil || r.CopyUpdatedAt.Before(*oldest) {
			oldest = r.CopyUpdatedAt
		}
		if newest == nil || r.CopyUpdatedAt.After(*newest) {
			newest = r.CopyUpdatedAt
		}
	}
	return oldest, newest
}
