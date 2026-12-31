package console

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"regexp"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/dbtrail/dbtrail/internal/sqlsandbox"
	"github.com/dbtrail/dbtrail/internal/views"
)

// One statement over the copies of several servers (#3927).
//
// The SQL card runs a statement on the selected server's copy. A statement
// there can also name a table of ANOTHER server of this installation, with
// three parts: <server>.<schema>.<table>, where <server> is that server's
// name or its id. Such a server is a guest of the statement. Names of one or
// two parts mean the selected server, as they always did.
//
// How it is done: each guest's views are generated inside a DuckDB database
// of the guest's name (views.Input.Database, what `bintrail views --database`
// does), appended to the selected server's script, and the worker is allowed
// the guests' snapshot directories beside the selected server's. The worker
// itself is unchanged.
//
// What a guest is held to:
//
//   - The copy only, from its newest snapshot. A guest's table is never read
//     with its recent changes (fresh mode), whatever the selected server
//     does, so the answer carries each guest's snapshot time.
//   - Its hidden tables and columns stay hidden: its views are generated with
//     its rules, a statement that could bind a hidden column's name to
//     another table is refused over every table it reads, and one guest with
//     rules turns the direct file readers off for the whole statement.
//   - Its copy must be local, with archive access on. A guest that cannot be
//     read refuses the statement, naming the guest: never an answer that
//     silently leaves a server out.
//
// Only the SQL card sets guests (handleSQL). The MySQL port, the PostgreSQL
// port and the MCP tools run without them, and a name with a catalog means
// there what it meant before.

// sqlMaxGuests is how many other servers one statement may name. Each one's
// views are built before the statement runs and all of them share the
// statement's memory, so the bound is small; it is not a measured edge.
const sqlMaxGuests = 4

// sqlGuest is one server a statement on another server's copy may name.
type sqlGuest struct {
	id, name string
	// aliases are the names the statement can write for it, folded: the
	// server's name and its id.
	aliases []string
	// refusal is why this server cannot be a guest; "" when it can. Said
	// only when the statement's parse names it (the candidates are picked
	// from the statement's text, which also matches a comment or a string).
	refusal string
	// in is its views' input, state views only, pinned to its newest
	// snapshot, with its hidden rules applied.
	in       views.Input
	copyDirs []string
	// The rest is a group member's alone (sql_group_fresh.go). bundle is its
	// server, tails its newest captured changes on a port, nil for none.
	bundle *bundle
	tails  *tailKeeper
	// through, snapshotOnly and oldRows are groupMemberFresh's through, why
	// and old, for the answer's note.
	through      time.Time
	snapshotOnly string
	oldRows      string
}

// sqlGuests is what a statement's context carries: the servers it may name,
// and, once it ran, the ones it did.
type sqlGuests struct {
	list []*sqlGuest
	// read is set by each run's callback (a statement can run more than once:
	// an earlier copy, a retry), so it describes the run that answered.
	read []sqlGuestRead
}

// sqlGuestRead is one other server a statement read, for the answer.
type sqlGuestRead struct {
	ID            string     `json:"id"`
	Name          string     `json:"name"`
	CopyUpdatedAt *time.Time `json:"copy_updated_at"`
	// For the ports' note on a group's answer: how far its newest captured
	// changes reach (zero: read from its snapshot alone), why a server in
	// fresh mode was read without them, and what may hold old rows.
	through      time.Time
	snapshotOnly string
	oldRows      string
}

type sqlGuestsKey struct{}

func withSQLGuests(ctx context.Context, g *sqlGuests) context.Context {
	if g == nil || len(g.list) == 0 {
		return ctx
	}
	return context.WithValue(ctx, sqlGuestsKey{}, g)
}

func sqlGuestsFrom(ctx context.Context) *sqlGuests {
	g, _ := ctx.Value(sqlGuestsKey{}).(*sqlGuests)
	return g
}

// sqlGuestMentioned reports whether the statement's text could name a server
// by alias as the first part of a dotted name: the alias, bare or in double
// quotes, followed by a dot. It reads text, not a parse, so it also answers
// yes for a comment or a string; the parse decides later (sqlSplitGuestRefs).
func sqlGuestMentioned(foldedStatement, alias string) bool {
	if alias == "" {
		return false
	}
	return strings.Contains(foldedStatement, alias+".") || strings.Contains(foldedStatement, alias+`".`)
}

// sqlGuestCandidates prepares the other servers the statement's text may
// name. A server that cannot be a guest is still returned, with its refusal,
// so that a statement that really names it is told why.
func (s *Server) sqlGuestCandidates(ctx context.Context, allowed func(*bundle) bool, home *bundle, statement string) *sqlGuests {
	if home == nil || s.cm == nil || s.cm.reg == nil {
		return nil
	}
	folded := sqlFoldName(statement)
	if !strings.Contains(folded, ".") {
		return nil
	}
	out := &sqlGuests{}
	for _, e := range s.cm.reg.List() {
		if e.ID == home.serverID {
			continue
		}
		// Not a name the worker's DuckDB already has (memory, temp, main...):
		// a server named that way is reached by its id.
		var aliases []string
		for _, a := range []string{sqlFoldName(e.ID), sqlFoldName(e.Name)} {
			if a != "" && !slices.Contains(aliases, a) && !views.TakenDatabaseName(a) {
				aliases = append(aliases, a)
			}
		}
		if !slices.ContainsFunc(aliases, func(a string) bool { return sqlGuestMentioned(folded, a) }) {
			continue
		}
		g := &sqlGuest{id: e.ID, name: e.Name, aliases: aliases}
		out.list = append(out.list, g)
		s.prepareSQLGuest(ctx, allowed, g)
	}
	if len(out.list) == 0 {
		return nil
	}
	return out
}

// prepareSQLGuest resolves a guest's copy and builds its views' input, or
// sets why it cannot be read.
func (s *Server) prepareSQLGuest(ctx context.Context, allowed func(*bundle) bool, g *sqlGuest) {
	label := sqlGuestLabel(g)
	b, err := s.cm.Resolve(ctx, g.id)
	if err != nil {
		g.refusal = fmt.Sprintf("server %s cannot be read: %s", label, err.Error())
		return
	}
	if !allowed(b) {
		g.refusal = fmt.Sprintf("SQL on the copy is not available for server %s (archive access is off for it, or this session may not run SQL)", label)
		return
	}
	if strings.HasPrefix(b.sqlCopySource(), "s3://") {
		g.refusal = fmt.Sprintf("server %s keeps its copy only on S3, and a statement reads local copies: %s", label, s.sqlNotLocalMessage(b))
		return
	}
	buildCtx, cancel := context.WithTimeout(ctx, baselineListTimeout)
	in, err := s.buildViewsInput(buildCtx, b, sqlStateTablesRequest)
	cancel()
	switch {
	case err != nil:
		g.refusal = fmt.Sprintf("the copy of server %s cannot be read: %s", label, err.Error())
		return
	case in.NeedsS3():
		g.refusal = fmt.Sprintf("server %s keeps its copy only on S3, and a statement reads local copies", label)
		return
	case len(in.Baselines) == 0 || !in.RendersAnyView():
		g.refusal = fmt.Sprintf("server %s has no snapshot to read yet", label)
		return
	}
	dirs := sqlCopyDirs(in)
	if dir, file, covered := dirCoversConfig(dirs, s.protectedConfigFiles()); covered {
		g.refusal = fmt.Sprintf("the copy directory %s of server %s contains the console's own configuration (%s), so SQL cannot run over it", dir, label, file)
		return
	}
	g.in, g.copyDirs, g.bundle = in, dirs, b
}

// sqlGuestLabel names a guest in a message: its name, or its id without one.
func sqlGuestLabel(g *sqlGuest) string {
	if g.name != "" {
		return fmt.Sprintf("%q", g.name)
	}
	return fmt.Sprintf("%q", g.id)
}

// usable are the guests whose copy can be read.
func (g *sqlGuests) usable() []*sqlGuest {
	if g == nil {
		return nil
	}
	var out []*sqlGuest
	for _, x := range g.list {
		if x.refusal == "" {
			out = append(out, x)
		}
	}
	return out
}

// copyDirs are the directories of every guest that can be read. They are
// given to the worker before it parses the statement, so they are the
// candidates', not only those of the guests the statement turns out to name.
func (g *sqlGuests) copyDirs() []string {
	var out []string
	for _, x := range g.usable() {
		out = append(out, x.copyDirs...)
	}
	return out
}

// hidden reports whether any guest that can be read has hidden rules: the
// worker then refuses the direct file readers for the whole statement, since
// the guests' files are among those it may read.
func (g *sqlGuests) hidden() bool {
	for _, x := range g.usable() {
		if x.in.Hidden != nil {
			return true
		}
	}
	return false
}

// pin keeps every readable guest's snapshot from the cleanup while the
// statement runs, as the selected server's is kept. The returned function
// releases them.
func (g *sqlGuests) pin() func() {
	var release []func()
	for _, x := range g.usable() {
		if f := sqlPinSnapshot(x.in); f != nil {
			release = append(release, f)
		}
	}
	return func() {
		for _, f := range release {
			f()
		}
	}
}

// byAlias is the guest a catalog names, nil when it names none.
func (g *sqlGuests) byAlias(catalog string) *sqlGuest {
	if g == nil || catalog == "" {
		return nil
	}
	folded := sqlFoldName(catalog)
	for _, x := range g.list {
		if slices.Contains(x.aliases, folded) {
			return x
		}
	}
	return nil
}

// sqlGuestUse is one guest as a statement names it: under which database
// names, and which tables.
type sqlGuestUse struct {
	guest *sqlGuest
	// refsByAlias are the references to it, by the catalog as written
	// (folded): a statement may name one server by its name and by its id.
	refsByAlias map[string][]sqlsandbox.TableRef
}

// sqlSplitGuestRefs takes the references to guests out of a statement's
// parse. What is left is what the selected server's own rules read, exactly
// as for a statement that names no other server.
func sqlSplitGuestRefs(refs sqlsandbox.Refs, g *sqlGuests) (sqlsandbox.Refs, []sqlGuestUse) {
	if g == nil {
		return refs, nil
	}
	isGuest := func(r sqlsandbox.TableRef) bool { return g.byAlias(r.Catalog) != nil }
	if !slices.ContainsFunc(refs.Tables, isGuest) {
		return refs, nil
	}
	home := refs
	home.Tables = nil
	uses := map[*sqlGuest]*sqlGuestUse{}
	var order []*sqlGuest
	for _, r := range refs.Tables {
		guest := g.byAlias(r.Catalog)
		if guest == nil {
			home.Tables = append(home.Tables, r)
			continue
		}
		u := uses[guest]
		if u == nil {
			u = &sqlGuestUse{guest: guest, refsByAlias: map[string][]sqlsandbox.TableRef{}}
			uses[guest] = u
			order = append(order, guest)
		}
		alias := sqlFoldName(r.Catalog)
		u.refsByAlias[alias] = append(u.refsByAlias[alias], r)
	}
	home.StarTables = slices.DeleteFunc(slices.Clone(refs.StarTables), isGuest)
	out := make([]sqlGuestUse, 0, len(order))
	for _, guest := range order {
		out = append(out, *uses[guest])
	}
	return home, out
}

// sqlGuestPlan is what a statement's guests add to its script.
type sqlGuestPlan struct {
	script string
	// tables are the guests' tables the statement reads, for the checks that
	// run over every table of a statement.
	tables []views.BaselineTable
	read   []sqlGuestRead
	// printNote is sqlFixedPrintNote of the first guest that has one, for the
	// MySQL port without routing.
	printNote string
}

// sqlPlanGuests builds the guests' part of a statement's script, or says why
// the statement is refused.
//
// most is how many servers uses may hold: sqlMaxGuests for a statement that
// names other servers, a group's own bound for one over a group.
//
// sess is the statement's session. Under a time zone other than UTC, a
// DATETIME of a server's table is read as the wall clock it is, as the
// selected server's tables are (sqlWallClockDatetimes), or the statement is
// refused: it would be answered shifted by the zone.
func sqlPlanGuests(uses []sqlGuestUse, most int, chainLimit int64, memory string, sess sqlsandbox.Session) (sqlGuestPlan, *sqlRefusal) {
	var plan sqlGuestPlan
	if len(uses) > most {
		return plan, &sqlRefusal{http.StatusUnprocessableEntity, fmt.Sprintf(
			"the statement names %d other servers, and one statement reads at most %d beside the selected one", len(uses), most)}
	}
	var b strings.Builder
	for _, u := range uses {
		g := u.guest
		label := sqlGuestLabel(g)
		if g.refusal != "" {
			return plan, &sqlRefusal{http.StatusConflict, g.refusal}
		}
		aliases := make([]string, 0, len(u.refsByAlias))
		for a := range u.refsByAlias {
			aliases = append(aliases, a)
		}
		sort.Strings(aliases)
		for _, alias := range aliases {
			want := views.ViewSet{}
			for _, r := range u.refsByAlias[alias] {
				if r.Schema == "" {
					return plan, &sqlRefusal{http.StatusUnprocessableEntity, fmt.Sprintf(
						"%s.%s names server %s without a schema; write the table of another server with three parts, <server>.<schema>.<table>",
						r.Catalog, r.Name, label)}
				}
				schema, name := sqlFoldName(r.Schema), sqlFoldName(r.Name)
				matched := false
				for _, n := range g.in.ViewNames() {
					if sqlFoldName(n.View) == name && sqlFoldName(n.Schema) == schema {
						want[n.Key] = true
						matched = true
					}
				}
				if !matched {
					return plan, &sqlRefusal{http.StatusUnprocessableEntity, fmt.Sprintf(
						"server %s has no table %s.%s in its copy (or it is hidden by that server's rules)", label, r.Schema, r.Name)}
				}
			}
			in := g.in
			in.Database = alias
			in.OnlyViews = want
			if sess.TimeZone != "" {
				if !sess.PostgresRules {
					tables, unknown := sqlWallClockDatetimes(in)
					if unknown != "" {
						return plan, &sqlRefusal{http.StatusConflict, fmt.Sprintf(
							"the session time zone (SET time_zone) cannot be applied to %s of server %s: that table's column types are not available, "+
								"so a DATETIME cannot be told from a TIMESTAMP; SET time_zone = 'UTC' to read it", unknown, label)}
					}
					in.Baselines = tables
				}
				in.NonUTCSession = true
			}
			if plan.printNote == "" && sess.MySQLText {
				plan.printNote = sqlFixedPrintNote(in)
			}
			named := in.SelectedBaselines()
			if h := sqlChainTooHeavy(named, chainLimit, sqlFileSize); h.Table != "" {
				return plan, &sqlRefusal{http.StatusUnprocessableEntity, fmt.Sprintf("server %s: %s", label,
					sqlChainTooHeavyMessage(h, chainLimit, memory))}
			}
			plan.tables = append(plan.tables, named...)
			if sess.TrimPadded {
				in.Baselines = views.WithPaddingTrimmed(in.Baselines)
			}
			b.WriteString("\n")
			b.WriteString(views.Generate(in))
		}
		read := sqlGuestRead{ID: g.id, Name: g.name, through: g.through, snapshotOnly: g.snapshotOnly, oldRows: g.oldRows}
		if !g.in.BaselineSnapshot.IsZero() {
			at := g.in.BaselineSnapshot.UTC()
			read.CopyUpdatedAt = &at
		}
		plan.read = append(plan.read, read)
	}
	plan.script = b.String()
	return plan, nil
}

// sqlGuestsHeader lists the other servers a CSV answer read, with each one's
// snapshot time: a file carries no note above it.
func sqlGuestsHeader(read []sqlGuestRead) string {
	parts := make([]string, len(read))
	for i, o := range read {
		parts[i] = o.ID
		if o.CopyUpdatedAt != nil {
			parts[i] += "@" + o.CopyUpdatedAt.UTC().Format(time.RFC3339)
		}
	}
	return strings.Join(parts, ", ")
}

// sqlNoSuchCatalog is DuckDB's error for a first name part that is no
// database of the session.
var sqlNoSuchCatalog = regexp.MustCompile(`Catalog "([^"]+)" does not exist`)

// sqlUnknownServer turns DuckDB's "Catalog ... does not exist" into a refusal
// that says what the first part of a three-part name is and which servers it
// can be (#3928). Any other error is returned as it is.
func (s *Server) sqlUnknownServer(err error, home *bundle) error {
	if err == nil || home == nil || s.cm == nil || s.cm.reg == nil {
		return err
	}
	var qerr *sqlsandbox.QueryError
	if !errors.As(err, &qerr) {
		return err
	}
	m := sqlNoSuchCatalog.FindStringSubmatch(err.Error())
	if m == nil {
		return err
	}
	var others []string
	for _, e := range s.cm.reg.List() {
		if e.ID == home.serverID {
			if sqlFoldName(m[1]) == sqlFoldName(e.ID) || (e.Name != "" && sqlFoldName(m[1]) == sqlFoldName(e.Name)) {
				return &sqlRefusal{Status: http.StatusBadRequest, Message: fmt.Sprintf(
					"%q is the selected server: name its tables with two parts, <schema>.<table>", m[1])}
			}
			continue
		}
		if e.Name != "" {
			others = append(others, e.Name)
		} else {
			others = append(others, e.ID)
		}
	}
	msg := fmt.Sprintf("no server is named %q. In <server>.<schema>.<table> the first part is another server of this installation", m[1])
	if len(others) == 0 {
		msg += ", and there is no other server here"
	} else {
		slices.Sort(others)
		msg += ": " + strings.Join(others, ", ")
	}
	return &sqlRefusal{Status: http.StatusBadRequest, Message: msg + ". Tables of the selected server take two parts, <schema>.<table>"}
}
