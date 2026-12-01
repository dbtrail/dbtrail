package pgstreamrun

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"

	"github.com/dbtrail/dbtrail/internal/cliutil"
	"github.com/dbtrail/dbtrail/internal/event"
	"github.com/dbtrail/dbtrail/internal/pgcapture"
)

// FixBlock is what `server add --flavor postgres` prints after a check
// failed. DBTrail runs none of it (validate, don't create).
type FixBlock struct {
	// Script is the block to paste, empty when there is none. Names of the
	// database, chosen by whoever can create a table, are only in the SQL of
	// its quoted here-document, and it has no shell comment, which an
	// interactive zsh runs.
	Script string
	// Notes are what is left to the person: text to read, not to paste.
	Notes []string
}

// fixDelimiter ends the here-document. No line of the SQL can be it: each
// starts with a keyword, a backslash or two spaces.
const fixDelimiter = "DBTRAIL_FIX"

// managedDocs is where logical replication is explained for a provider's
// PostgreSQL.
const managedDocs = "https://dbtrail.com/docs/postgresql/managed/"

// fixInput is what renderFix makes the block from.
type fixInput struct {
	Database, Role, Publication, Schemas string
	OtherSlots                           string // logical slots of the database with another plugin, named
	PublicationExists                    bool
	WalNotLogical, OwnServer             bool
	Tables                               []pgcapture.FixTable
}

// FixFor makes the block of a source with a failed check, over a connection
// of its own. It only reads.
func FixFor(ctx context.Context, cfg PGDoctorConfig) FixBlock {
	ctx, cancel := context.WithTimeout(ctx, doctorTimeout)
	defer cancel()
	pc, err := pgx.ParseConfig(cfg.QueryDSN)
	if err != nil {
		return FixBlock{} // the checks say it
	}
	pc.RuntimeParams["client_encoding"] = "UTF8" // the names, of a database in another encoding too
	conn, err := pgx.ConnectConfig(ctx, pc)
	if err != nil {
		return FixBlock{}
	}
	defer conn.Close(context.Background())
	in := fixInput{Publication: cfg.Publication, Schemas: strings.TrimSpace(cfg.Schemas)}
	var version int
	// A slot with another plugin (wal2json, say) reads every table, with no
	// publication to say so.
	if err := conn.QueryRow(ctx, `SELECT current_database()::text, current_user::text, current_setting('server_version_num')::int,
		current_setting('wal_level') <> 'logical', EXISTS (SELECT 1 FROM pg_publication WHERE pubname = $1),
		COALESCE((SELECT string_agg(slot_name::text, ', ' ORDER BY slot_name) FROM pg_replication_slots
		          WHERE slot_type = 'logical' AND database = current_database() AND plugin <> 'pgoutput'), '')`, cfg.Publication).
		Scan(&in.Database, &in.Role, &version, &in.WalNotLogical, &in.PublicationExists, &in.OtherSlots); err != nil {
		return noFix(err)
	}
	if version < 150000 {
		return FixBlock{} // the catalog it is made from is PostgreSQL 15's
	}
	tables, err := pgcapture.QueryFixTables(ctx, conn, cfg.Publication)
	if err != nil {
		return noFix(err)
	}
	if in.WalNotLogical {
		if in.OwnServer, err = pgcapture.QueryOwnServer(ctx, conn); err != nil {
			in.OwnServer = false
		}
	}
	in.Tables = fixScope(tables, in.PublicationExists, cliutil.BuildIndexFilters(cfg.Schemas, cfg.Tables))
	return renderFix(in)
}

// fixScope keeps the tables capture would take. The filters are over the name
// a change is published as: for a publication that is there the table's own,
// or the root's where it publishes through the root; for a new one, which does
// not, each partition's own. A tree with a partition on each side of the
// filters is left out: its changes would be published and dropped. Pure.
func fixScope(tables []pgcapture.FixTable, exists bool, filters event.Filters) []pgcapture.FixTable {
	in, out := map[[2]string]bool{}, map[[2]string]bool{}
	for _, t := range tables {
		if filters.Matches(t.Schema, t.Table) {
			in[[2]string{t.RootSchema, t.RootTable}] = true
		} else {
			out[[2]string{t.RootSchema, t.RootTable}] = true
		}
	}
	rootPublished := map[[2]string]bool{}
	for _, t := range tables {
		if t.Published {
			rootPublished[[2]string{t.Schema, t.Table}] = true
		}
	}
	var kept []pgcapture.FixTable
	for _, t := range tables {
		root := [2]string{t.RootSchema, t.RootTable}
		switch {
		case !exists && in[root]:
			if out[root] && t.LeftOut == "" {
				t.LeftOut = "--schemas takes part of its partition tree and not the rest"
			}
			kept = append(kept, t)
		case exists && rootPublished[root] && filters.Matches(t.RootSchema, t.RootTable),
			exists && !rootPublished[root] && t.Published && filters.Matches(t.Schema, t.Table):
			kept = append(kept, t)
		}
	}
	return kept
}

func noFix(err error) FixBlock {
	return FixBlock{Notes: []string{"DBTrail could not put the fixes together in one block: " + shown(err.Error())}}
}

// unpasteable is a character no line of the block holds: control characters
// (a pasted line would end there, or the terminal act on it), Unicode's line
// and paragraph breaks, invisible format and direction marks, bytes that are
// no UTF-8, and !, which an interactive shell expands from its history, in a
// here-document too.
func unpasteable(r rune) bool {
	return unicode.In(r, unicode.Cc, unicode.Cf, unicode.Zl, unicode.Zp) || r == utf8.RuneError || r == '!'
}

func cannotPaste(names ...string) bool {
	return slices.ContainsFunc(names, func(n string) bool { return strings.ContainsFunc(n, unpasteable) })
}

// shown is a text for a note: one line, with nothing a shell would run were
// it pasted between double quotes.
func shown(s string) string {
	return strings.Map(func(r rune) rune {
		if r != '!' && unpasteable(r) || r == '$' || r == '`' {
			return '?'
		}
		return r
	}, s)
}

// Printable is a text of any lines without what a terminal would act on: an
// escape, a carriage return, a direction mark. It may hold a name of the
// source, chosen by whoever can create a table there.
func Printable(s string) string {
	return strings.Map(func(r rune) rune {
		if r != '!' && r != '\n' && unpasteable(r) {
			return '?'
		}
		return r
	}, s)
}

func shQuote(s string) string { return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'" }

func qualified(schema, table string) string { return pgx.Identifier{schema, table}.Sanitize() }

// renderFix makes the block: the grants, REPLICA IDENTITY FULL one table at a
// time, and last the publication, which is not made if a table could not be
// put at FULL (without it, a table with no key would refuse the application's
// UPDATE and DELETE once published). A publication that is there is never
// changed. Every statement can be run again. Pure.
func renderFix(in fixInput) FixBlock {
	var notes, usage, sel, full, list, reasons []string
	left := map[string][]string{}
	odd := map[string]bool{}
	for _, t := range in.Tables {
		if cannotPaste(t.Schema, t.Table) {
			odd[qualified(t.RootSchema, t.RootTable)] = true
		}
	}
	for _, t := range in.Tables {
		name, root := qualified(t.Schema, t.Table), qualified(t.RootSchema, t.RootTable)
		why := t.LeftOut
		if odd[root] {
			why = "its name, or the name of one of its partitions, has a character that cannot be pasted in a terminal"
		}
		if why != "" {
			if in.PublicationExists && t.Full {
				continue // nothing was to be done to it
			}
			if left[why] == nil {
				reasons = append(reasons, why)
			}
			if !slices.Contains(left[why], root) {
				left[why] = append(left[why], root)
			}
			continue
		}
		role := pgx.Identifier{in.Role}.Sanitize()
		if g := "GRANT USAGE ON SCHEMA " + (pgx.Identifier{t.Schema}).Sanitize() + " TO " + role + ";"; t.NoUsage && !slices.Contains(usage, g) {
			usage = append(usage, g)
		}
		if t.NoSelect {
			sel = append(sel, "GRANT SELECT ON TABLE "+name+" TO "+role+";")
		}
		if !t.Full {
			full = append(full, "ALTER TABLE "+name+" REPLICA IDENTITY FULL;")
		}
		if name == root && !in.PublicationExists {
			list = append(list, "  ONLY "+name)
		}
	}
	for _, why := range reasons {
		names, more := left[why], ""
		if len(names) > 20 {
			names, more = names[:20], fmt.Sprintf(" and %d more", len(names)-20)
		}
		notes = append(notes, "Left out, because "+why+". Decide about: "+shown(strings.Join(names, ", "))+more+".")
	}
	if len(reasons) > 0 {
		notes = append(notes, "A check above may print ALTER TABLE ... REPLICA IDENTITY FULL for the tables left out: do not run it until you decide.")
	}
	if in.PublicationExists && len(full) > 0 {
		notes = append(notes, "The publication is there, so the block does not change it: what a check says about the publication itself is yours to run.")
	} else if !in.PublicationExists {
		where := "of the database"
		if in.Schemas != "" {
			where = "in the schemas " + shown(in.Schemas)
		}
		if len(list) == 0 {
			notes = append(notes, "The publication does not exist, and there is no table "+where+" for the block to put in it.")
			full = nil
		} else {
			notes = append(notes, "The block makes the publication with the tables "+where+", except those left out. Tables created later, unlogged ones and those of extensions are not in it. To record fewer, give --schemas.")
		}
	}
	if len(full) > 0 {
		notes = append(notes, "At REPLICA IDENTITY FULL each UPDATE and DELETE writes the whole earlier row to the WAL, so the tables write more of it.")
		if in.OtherSlots != "" {
			notes = append(notes, "Logical slots of this database that do not use pgoutput: "+shown(in.OtherSlots)+". What their readers receive of these tables would change too: decide before you paste the block.")
		}
	}
	sql := slices.Concat(usage, sel, full)
	if len(list) > 0 {
		sql = append(sql, "SELECT NOT EXISTS (SELECT 1 FROM pg_catalog.pg_publication WHERE pubname OPERATOR(pg_catalog.=) '"+strings.ReplaceAll(in.Publication, "'", "''")+"') AS dbtrail_make \\gset",
			`\if :dbtrail_make`, "CREATE PUBLICATION "+(pgx.Identifier{in.Publication}).Sanitize()+" FOR TABLE", strings.Join(list, ",\n")+";", `\endif`)
	} else if len(full) == 0 {
		sql = nil // grants alone fix no failed check
	}
	if in.WalNotLogical && !in.OwnServer {
		notes = append(notes, "wal_level: this PostgreSQL looks like a managed one, or DBTrail could not tell. How to turn logical replication on there: "+managedDocs)
	}
	wal := in.WalNotLogical && in.OwnServer
	if len(sql) == 0 && !wal {
		return FixBlock{Notes: notes}
	}
	if cannotPaste(in.Database, in.Role, in.Publication) {
		return FixBlock{Notes: append(notes, "There is no block to paste: the name of the database, of the role DBTrail connects as or of the publication has a character that cannot be pasted in a terminal.")}
	}
	// PGSERVICE would win over the PGHOST the person set.
	psql := "env -u PGSERVICE PGCLIENTENCODING=UTF8 PGDATABASE=" + shQuote(in.Database) + " psql -X -v ON_ERROR_STOP=1"
	walCmd := psql + ` -c "ALTER SYSTEM SET wal_level = 'logical'"`
	if wal {
		notes = append(notes, "wal_level takes effect when PostgreSQL restarts. After the block, restart it on the machine where it runs, when it can stop for a few seconds.")
	}
	if len(sql) == 0 {
		return FixBlock{Script: walCmd + "\n", Notes: notes}
	}
	script := psql + " <<'" + fixDelimiter + "'"
	if wal {
		script += " && " + walCmd
	}
	// search_path first: nothing another user made in public, nor a search_path
	// of the role or the database, decides what a name or an operator is.
	script += "\nSET search_path = pg_catalog;\nSET standard_conforming_strings = on;\nSET lock_timeout = '3s';\n" + strings.Join(sql, "\n") + "\n" + fixDelimiter + "\n"
	return FixBlock{Script: script, Notes: notes}
}
