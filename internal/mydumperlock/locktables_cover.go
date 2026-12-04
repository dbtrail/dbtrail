package mydumperlock

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"unicode/utf8"

	"github.com/go-sql-driver/mysql"
)

// LockTablesCover is what SHOW GRANTS says about LOCK TABLES for a lock-all
// read of some schemas, asked before the first read (server add's checks).
//
// CheckPrivileges accepts LOCK TABLES at any scope, because a pattern may or
// may not cover a schema and a false refusal there stops a read that works.
// The checks ask more: schema by schema, with a third answer where the grants
// do not decide it.
type LockTablesCover struct {
	// Missing are the schemas the grants do not cover, Unsure those they
	// cannot decide.
	Missing, Unsure []string
	// Object is how the account's grants already spell a schema, when they
	// name it: `my\_shop`.*, as SHOW GRANTS has it, in backquotes. MySQL keeps one row per
	// spelling and reads only one of them, so a GRANT that fixes this has to
	// use the spelling that is there.
	Object map[string]string
	// Everywhere: no schema was asked about and LOCK TABLES is granted on
	// none, so there is nothing to list in Missing.
	Everywhere bool
	// NoTables: no schema was asked about and the account sees no table, so
	// there is nothing to decide about a grant that is not on everything.
	NoTables bool
}

// systemSchemas are never in a full read.
const systemSchemas = "'information_schema','performance_schema','mysql','sys'"

// LockTablesOn reads the account's grants on db. With no schemas it asks
// about every one the account sees a table in, which is what a read of all of
// them locks: mydumper (measured with 1.0.3-1) locks nothing in a schema that
// is empty or holds only views, routines or events.
func LockTablesOn(ctx context.Context, db *sql.DB, schemas []string) (LockTablesCover, error) {
	g, err := parseGrants(ctx, db)
	if err != nil {
		return LockTablesCover{}, err
	}
	out := LockTablesCover{Object: map[string]string{}}
	if len(schemas) == 0 {
		if !g.grantedAnywhere("LOCK TABLES") {
			return LockTablesCover{Everywhere: true}, nil
		}
		if schemas, err = schemasWithTables(ctx, db); err != nil {
			return LockTablesCover{}, err
		}
		if len(schemas) == 0 && (!g.grantedGlobally("LOCK TABLES") || len(g.revoked) > 0) {
			return LockTablesCover{NoTables: true}, nil
		}
	}
	for _, s := range schemas {
		covered, unsure, byPattern, object := g.lockTablesOn(s)
		if covered && byPattern {
			// With partial_revokes on, MySQL reads _ and % in a grant as
			// themselves: the pattern covers nothing but its own name.
			literal, err := partialRevokes(ctx, db)
			if err != nil {
				return LockTablesCover{}, err
			}
			covered = !literal
		}
		switch {
		case unsure:
			out.Unsure = append(out.Unsure, s)
		case !covered:
			out.Missing = append(out.Missing, s)
		}
		if object != "" {
			out.Object[s] = object
		}
	}
	return out, nil
}

// lockTablesOn decides LOCK TABLES on one schema. byPattern: only a grant with
// a wildcard covers it. object: how the grants spell the schema itself, when
// one spelling does.
func (g *grantSet) lockTablesOn(schema string) (covered, unsure, byPattern bool, object string) {
	if g.grantedGlobally("LOCK TABLES") {
		blocking, undecidable := g.revokesAffecting("LOCK TABLES", []string{schema})
		return len(blocking) == 0 && len(undecidable) == 0, len(undecidable) > 0 && len(blocking) == 0, false, ""
	}
	// What each database-level grant on this schema gives, by its spelling.
	const (
		named = iota
		pattern
		folded // the name, or a pattern, in other capitals: the server's own setting decides
	)
	var has, lacks [3]int
	unread := false
	lock := map[string]bool{}
	for _, p := range []string{"LOCK TABLES", "ALL PRIVILEGES"} {
		for _, o := range g.scoped[p] {
			lock[o] = true
		}
	}
	seen := map[string]bool{}
	for _, objs := range g.scoped {
		for _, o := range objs {
			if seen[o] {
				continue
			}
			seen[o] = true
			quoted, isSchema := strings.CutSuffix(o, ".*")
			if !isSchema {
				continue // a table's grant: LOCK TABLES has no such level
			}
			name, ok := unquoteIdentifier(quoted)
			if !ok {
				unread = unread || lock[o]
				continue
			}
			kind := pattern
			switch {
			case unescapeGrant(name) == schema || name == schema:
				kind = named
				object = "`" + strings.ReplaceAll(name, "`", "``") + "`.*"
			case strings.EqualFold(unescapeGrant(name), schema):
				kind = folded
			case grantPatternMatches(name, schema):
			case grantPatternMatches(strings.ToLower(name), strings.ToLower(schema)):
				kind = folded
			default:
				continue
			}
			if lock[o] {
				has[kind]++
			} else {
				lacks[kind]++
			}
		}
	}
	if has[named]+lacks[named] > 1 {
		object = "" // two spellings of it: which one MySQL reads is not ours to say
	}
	switch {
	case has[named] > 0 && lacks[named] == 0:
		return true, false, false, object
	case has[named] == 0 && lacks[named] == 0 && has[pattern] > 0 && lacks[pattern] == 0:
		return true, false, true, object
	case has[named]+has[pattern]+has[folded] > 0 || unread:
		// MySQL reads ONE database row for a schema, the most specific, so a
		// pattern's LOCK TABLES may not reach a schema another grant names.
		return false, true, false, object
	}
	return false, false, false, object
}

// unquoteIdentifier reads a quoted name as SHOW GRANTS writes it: `a“b`, or
// "a""b" under ANSI_QUOTES.
func unquoteIdentifier(s string) (string, bool) {
	if len(s) < 3 || (s[0] != '`' && s[0] != '"') || s[len(s)-1] != s[0] {
		return "", false
	}
	q := s[:1]
	return strings.ReplaceAll(s[1:len(s)-1], q+q, q), true
}

// unescapeGrant is the schema a grant's pattern names: `my\_shop` is my_shop.
func unescapeGrant(p string) string {
	return strings.NewReplacer(`\_`, "_", `\%`, "%", `\\`, `\`).Replace(p)
}

// grantPatternMatches is MySQL's reading of a schema pattern in a GRANT: % any
// run, _ any one character, a backslash before either for itself.
func grantPatternMatches(p, s string) bool {
	for len(p) > 0 {
		switch {
		case p[0] == '%':
			for i := 0; i <= len(s); i++ {
				if grantPatternMatches(p[1:], s[i:]) {
					return true
				}
			}
			return false
		case p[0] == '\\' && len(p) > 1:
			if s == "" || s[0] != p[1] {
				return false
			}
			p, s = p[2:], s[1:]
			continue
		case s == "":
			return false
		case p[0] == '_':
			_, n := utf8.DecodeRuneInString(s)
			p, s = p[1:], s[n:]
			continue
		case p[0] != s[0]:
			return false
		}
		p, s = p[1:], s[1:]
	}
	return s == ""
}

func schemasWithTables(ctx context.Context, db *sql.DB) ([]string, error) {
	rows, err := db.QueryContext(ctx, "SELECT DISTINCT TABLE_SCHEMA FROM information_schema.TABLES WHERE TABLE_TYPE = 'BASE TABLE' AND TABLE_SCHEMA NOT IN ("+systemSchemas+") ORDER BY TABLE_SCHEMA")
	if err != nil {
		return nil, fmt.Errorf("cannot list the schemas a full read would dump: %w", err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var s string
		if err := rows.Scan(&s); err != nil {
			return nil, fmt.Errorf("cannot list the schemas a full read would dump: %w", err)
		}
		out = append(out, s)
	}
	return out, rows.Err()
}

// partialRevokes reads @@partial_revokes; a server without it (MySQL before
// 8.0.16, MariaDB) has it off.
func partialRevokes(ctx context.Context, db *sql.DB) (bool, error) {
	var on bool
	err := db.QueryRowContext(ctx, "SELECT @@partial_revokes").Scan(&on)
	var me *mysql.MySQLError
	if errors.As(err, &me) && me.Number == 1193 {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("cannot read @@partial_revokes: %w", err)
	}
	return on, nil
}
