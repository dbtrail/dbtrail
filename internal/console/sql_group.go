package console

import (
	"context"
	"errors"
	"fmt"
	"math"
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
// read from its last snapshot (on a port, with its newest captured changes
// when it is in fresh mode: sql_group_fresh.go), its hidden tables and columns left out,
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
//   - A statement that lists what there is (SHOW TABLES, information_schema)
//     sees the group's tables, those every member has, and not the members'
//     own databases (sqlGroupListing).
//
// The SQL page, the MCP sql tool (MCPSQLGroups) and the MySQL port
// (SQLOnGroup, #3925) all run a group's statement through runSQLGroup.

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
	// PrintNote is the MySQL port's warning about a column the copy prints
	// without its fixed decimals (sqlFixedPrintNote); "" when none.
	PrintNote string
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
// part resolve, "" for none. sess is what the caller's connection set for
// itself, nil for a caller that writes the copy's own dialect: the statement
// then runs under the members' rules (sqlCopySession).
func (s *Server) runSQLGroup(ctx context.Context, g ServerGroup, allowed func(*bundle) bool, user, statement, schema string, maxRows int, sess *sqlsandbox.Session) (sqlGroupOutcome, error) {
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
	if sess == nil {
		// One family per installation, so every member reads under the same
		// rules; the first member's say which.
		sess = &sqlsandbox.Session{}
		if b, err := s.cm.Resolve(ctx, g.Members[0]); err == nil {
			*sess = s.sqlCopySession(b)
		}
	}
	s.openGroupTails(ctx, members)
	slot, _, err := reserveSQLSlot(ctx, s.sqlRunner, user)
	if err != nil {
		return sqlGroupOutcome{}, err
	}
	defer slot.Release()
	defer members.pin()()
	memory, _ := s.sqlMemoryNow()

	var refusal *sqlRefusal
	var plan sqlGroupPlan
	job := sqlsandbox.Job{
		User:          user,
		CopyDirs:      members.copyDirs(),
		NoFileReaders: members.hidden(),
		Spatial:       s.sqlSpatial(*sess),
		ViewsFor: func(refs sqlsandbox.Refs) (string, error) {
			p, why := s.sqlGroupScript(ctx, g, members, refs, schema, statement, sqlChainLimit(memory), memory, *sess)
			if why != nil {
				refusal = why
				return "", why
			}
			plan = p
			return p.script, nil
		},
		SQL:     statement,
		Schema:  schema,
		Session: *sess,
		Limits: sqlsandbox.Limits{MaxRows: maxRows, MemoryLimit: memory,
			MaxResultBytes: s.sqlResultMemoryBytes(*sess), SpoolMaxBytes: sqlResultFileBytes(*sess)},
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
	return sqlGroupOutcome{Result: res, Read: plan.read, PrintNote: plan.printNote}, nil
}

// sqlGroupScript is the views script of a statement over a group: for every
// table the statement names, each member's view of it inside the member's
// own database, the checks that the members agree on its columns, and the
// group's view over them. A statement that names none and may read the
// catalog gets the group's listing instead (sqlGroupListing).
func (s *Server) sqlGroupScript(ctx context.Context, g ServerGroup, members *sqlGuests, refs sqlsandbox.Refs, schema, statement string, chainLimit int64, memory string, sess sqlsandbox.Session) (sqlGroupPlan, *sqlRefusal) {
	if len(refs.Since) > 0 {
		return sqlGroupPlan{}, &sqlRefusal{http.StatusUnprocessableEntity, sqlGroupNoSince}
	}
	var tables []sqlGroupTable
	seen := map[sqlGroupTable]bool{}
	listing := refs.Unsure
	for _, r := range refs.Tables {
		switch {
		case r.Catalog == "" && sqlSystemRelation(r):
			listing = true
			continue
		case r.Catalog != "":
			return sqlGroupPlan{}, &sqlRefusal{http.StatusUnprocessableEntity, fmt.Sprintf(
				"%s.%s.%s has three parts: on a group, name a table with two, <schema>.<table>; it is read from every server of the group, and the column %s says which",
				r.Catalog, r.Schema, r.Name, sqlGroupServerColumn)}
		case r.Schema == "" && !members.haveTable(sqlFoldName(schema), sqlFoldName(r.Name)):
			if sqlFoldName(r.Name) == "events" {
				return sqlGroupPlan{}, &sqlRefusal{http.StatusUnprocessableEntity,
					"the change history (events) is each server's own, and a group does not offer it: run the statement on one server"}
			}
			// A name of one part that is no server's table: another WITH of
			// the statement, a table function's alias, or a table DuckDB
			// will say it does not find.
			continue
		}
		t := sqlGroupTable{sqlFoldName(r.Schema), sqlFoldName(r.Name)}
		if t.schema == "" {
			t.schema = sqlFoldName(schema)
		}
		if !seen[t] {
			seen[t] = true
			tables = append(tables, t)
		}
	}
	if len(tables) == 0 && listing {
		return sqlGroupListing(g, members, schema, memory)
	}
	members, refusal := s.freshGroup(ctx, members, tables, sess, statement)
	if refusal != nil {
		refusal.Message = fmt.Sprintf("group %q cannot be read whole: %s", g.Name, refusal.Message)
		return sqlGroupPlan{}, refusal
	}
	plan, refusal := sqlPlanGuests(members.useOf(tables), sqlMaxGroupMembers, chainLimit, memory, sess)
	if refusal != nil {
		refusal.Message = fmt.Sprintf("group %q cannot be read whole: %s", g.Name, refusal.Message)
		return sqlGroupPlan{}, refusal
	}
	if why := sqlHiddenNameRefusal(refs, plan.tables); why != "" {
		return sqlGroupPlan{}, &sqlRefusal{http.StatusUnprocessableEntity, why}
	}
	// The members' views first. Then, as the checks that end the script
	// (sqlsandbox.ScriptChecks), each table's checks and its view: what stops
	// there is the statement's own refusal, not a failure of the worker.
	var b, group strings.Builder
	b.WriteString(plan.script)
	madeSchema := map[string]bool{}
	for _, t := range tables {
		schemaName, viewName := members.spelling(t)
		if !madeSchema[t.schema] {
			madeSchema[t.schema] = true
			b.WriteString("\nCREATE SCHEMA IF NOT EXISTS " + sqlQuoteIdent(schemaName) + ";\n")
		}
		group.WriteString(sqlGroupChecks(members, schemaName, viewName))
		group.WriteString("CREATE VIEW " + sqlQuoteIdent(schemaName) + "." + sqlQuoteIdent(viewName) + " AS\n" + sqlGroupUnion(members, schemaName, viewName, "*") + ";\n")
	}
	if schema != "" && !madeSchema[sqlFoldName(schema)] {
		b.WriteString("\nCREATE SCHEMA IF NOT EXISTS " + sqlQuoteIdent(schema) + ";\n")
	}
	if group.Len() > 0 {
		b.WriteString(sqlsandbox.ScriptChecks(group.String()))
	}
	// A statement that names no table (SELECT 1) read no member: plan.read is
	// then empty.
	return sqlGroupPlan{script: b.String(), read: plan.read, printNote: plan.printNote}, nil
}

// sqlGroupPlan is what a group's statement runs over.
type sqlGroupPlan struct {
	script    string
	read      []sqlGuestRead
	printNote string
}

// sqlGroupTable is a table of a group, by its folded names.
type sqlGroupTable struct{ schema, name string }

// sqlSystemRelation reports whether r names a relation of the copy's own
// catalog and no table of a source: SHOW DATABASES on the MySQL port, a
// client's or a model's question to information_schema, duckdb_tables.
func sqlSystemRelation(r sqlsandbox.TableRef) bool {
	switch sqlFoldName(r.Schema) {
	case "information_schema", "pg_catalog":
		return true
	case "":
		return strings.HasPrefix(sqlFoldName(r.Name), "duckdb_")
	}
	return false
}

// haveTable reports whether some member has the table, by folded names.
func (g *sqlGuests) haveTable(schema, name string) bool {
	if schema == "" {
		return false
	}
	for _, m := range g.list {
		for _, n := range m.in.ViewNames() {
			if sqlFoldName(n.Schema) == schema && sqlFoldName(n.View) == name {
				return true
			}
		}
	}
	return false
}

// spelling is t as the first member spells it: the members' names differ at
// most by case, which the copy does not tell apart.
func (g *sqlGuests) spelling(t sqlGroupTable) (schema, name string) {
	for _, n := range g.list[0].in.ViewNames() {
		if sqlFoldName(n.Schema) == t.schema && sqlFoldName(n.View) == t.name {
			return n.Schema, n.View
		}
	}
	return t.schema, t.name
}

// useOf is every member asked for the same tables; nil for none.
func (g *sqlGuests) useOf(tables []sqlGroupTable) []sqlGuestUse {
	if len(tables) == 0 {
		return nil
	}
	uses := make([]sqlGuestUse, 0, len(g.list))
	for _, m := range g.list {
		refs := make([]sqlsandbox.TableRef, len(tables))
		for i, t := range tables {
			refs[i] = sqlsandbox.TableRef{Catalog: m.aliases[0], Schema: t.schema, Name: t.name}
		}
		uses = append(uses, sqlGuestUse{guest: m, refsByAlias: map[string][]sqlsandbox.TableRef{m.aliases[0]: refs}})
	}
	return uses
}

// sqlGroupUnion reads one table of every member, with the column that names
// the server in front. columns is what is taken of each member's.
func sqlGroupUnion(members *sqlGuests, schema, view, columns string) string {
	parts := make([]string, len(members.list))
	for i, m := range members.list {
		parts[i] = "SELECT " + sqlQuoteString(sqlGroupMemberName(m)) + " AS " + sqlGroupServerColumn + ", " + columns + " FROM " +
			sqlQuoteIdent(m.aliases[0]) + "." + sqlQuoteIdent(schema) + "." + sqlQuoteIdent(view) + "\n"
	}
	return strings.Join(parts, "UNION ALL BY NAME\n")
}

// sqlGroupListing is the script of a statement that names no table and may
// list them (SHOW TABLES, SHOW DATABASES, information_schema): the tables
// every member has, each with the group's columns and no rows. The members'
// databases are detached at the end, so a listing holds the group's tables
// once and not every server's beside them. No row is read, so neither the
// limit on a table's pending changes nor the session's time zone applies.
func sqlGroupListing(g ServerGroup, members *sqlGuests, schema, memory string) (sqlGroupPlan, *sqlRefusal) {
	var tables []sqlGroupTable
	for _, n := range members.list[0].in.ViewNames() {
		t := sqlGroupTable{sqlFoldName(n.Schema), sqlFoldName(n.View)}
		common := true
		for _, m := range members.list[1:] {
			common = common && (&sqlGuests{list: []*sqlGuest{m}}).haveTable(t.schema, t.name)
		}
		if common {
			tables = append(tables, t)
		}
	}
	plan, refusal := sqlPlanGuests(members.useOf(tables), sqlMaxGroupMembers, math.MaxInt64, memory, sqlsandbox.Session{})
	if refusal != nil {
		refusal.Message = fmt.Sprintf("group %q cannot be read whole: %s", g.Name, refusal.Message)
		return sqlGroupPlan{}, refusal
	}
	var b, list strings.Builder
	b.WriteString(plan.script)
	schemas := map[string]bool{}
	create := func(name string) {
		if name != "" && !schemas[sqlFoldName(name)] {
			schemas[sqlFoldName(name)] = true
			b.WriteString("\nCREATE SCHEMA IF NOT EXISTS " + sqlQuoteIdent(name) + ";\n")
		}
	}
	for _, t := range tables {
		schemaName, viewName := members.spelling(t)
		create(schemaName)
		list.WriteString("CREATE TABLE " + sqlQuoteIdent(schemaName) + "." + sqlQuoteIdent(viewName) + " AS SELECT * FROM (\n" +
			sqlGroupUnion(members, schemaName, viewName, "COLUMNS(lambda c: lower(c) <> "+sqlQuoteString(sqlGroupServerColumn)+")") +
			") LIMIT 0;\n")
	}
	create(schema)
	if len(tables) > 0 {
		for _, m := range members.list {
			list.WriteString("DETACH " + sqlQuoteIdent(m.aliases[0]) + ";\n")
		}
		b.WriteString(sqlsandbox.ScriptChecks(list.String()))
	}
	return sqlGroupPlan{script: b.String()}, nil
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
