// Package readableschemas asks a MySQL or MariaDB source which databases an
// account can read, for a server added with no databases named: DBTrail
// records and copies those, instead of every database, so a copy never runs
// into one the account cannot read.
//
// The server answers, not a reading of the grants. A SELECT on a table that
// does not exist fails with 1146 (no such table) when the account holds
// SELECT on the database, and with 1142 (SELECT denied) when it does not:
// MySQL and MariaDB do not tell a table exists to an account with no right
// to it. Measured on MySQL 8.0.46 and 8.4.13 and MariaDB 11.4.14 with SELECT
// granted on *.*, on a database, by a pattern (`sh%`, and `sh_x`, whose _
// matches any one character), through a default role, and taken back by a
// partial revoke; SELECT on single tables and INSERT on a database answer
// 1142. So roles, patterns, partial revokes and lower_case_table_names are
// the server's own reading.
package readableschemas

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"

	"github.com/go-sql-driver/mysql"
)

// Result is what an account can read on a source.
type Result struct {
	// All: the account holds SELECT on *.* itself (SHOW GRANTS says so, and
	// a database nobody made answers as readable) and no partial revoke
	// takes SELECT back anywhere: it reads every database, those made later
	// included. Its server records every database, as a server added with
	// no databases named always did. SELECT on *.* through a role, or by a
	// pattern such as `%`, is not All: SHOW GRANTS does not show the one, and
	// the other could be any pattern a probe name happens to match.
	All bool
	// Schemas are the databases it can read, as information_schema.SCHEMATA
	// spells them (never folded to lower case: capture compares the names
	// the binary log carries with them byte for byte), sorted. Always empty
	// with All, which lists nothing; empty with All false: it reads none.
	Schemas []string
	// Unlisted are databases it can read and a server's list cannot hold:
	// the list is comma-separated and each name is trimmed, so a comma in a
	// name, or a space at either end of it, would name another database.
	Unlisted []string
	// Unreadable are databases information_schema lists for the account
	// (it holds some privilege there, or SELECT on single tables) that it
	// cannot read as a whole.
	Unreadable []string
	// Role: SHOW GRANTS names a role granted to the account. One that is
	// not active on login gives nothing to DBTrail's connections.
	Role bool
}

// probeTable is the table every probe reads. It is not meant to exist; if
// it does, the read succeeds, which is the same answer.
const probeTable = "dbtrail_readable_probe"

// systemSchemas are never recorded nor copied (the copy's own exclusion).
var systemSchemas = map[string]bool{"mysql": true, "sys": true, "performance_schema": true, "information_schema": true}

// errorNumber is the server's error number, 0 for no error, -1 for an error
// the server did not send.
func errorNumber(err error) int {
	if err == nil {
		return 0
	}
	var me *mysql.MySQLError
	if errors.As(err, &me) {
		return int(me.Number)
	}
	return -1
}

// readable says whether the account reads database schema. gone: the
// database does not exist (dropped since it was listed).
func readable(ctx context.Context, db *sql.DB, schema string) (ok, gone bool, err error) {
	q := "SELECT 1 FROM " + quote(schema) + "." + quote(probeTable) + " LIMIT 0"
	rows, qerr := db.QueryContext(ctx, q)
	if qerr == nil {
		rows.Close()
	}
	switch errorNumber(qerr) {
	case 0, 1146: // read, or no such table: SELECT is there
		return true, false, nil
	case 1142, 1044: // SELECT denied; access to the database denied
		return false, false, nil
	case 1049: // unknown database
		return false, true, nil
	}
	return false, false, fmt.Errorf("cannot tell whether database %s can be read: %w", schema, qerr)
}

func quote(name string) string { return "`" + strings.ReplaceAll(name, "`", "``") + "`" }

// Find asks db, connected as the account, which databases it can read.
func Find(ctx context.Context, db *sql.DB) (Result, error) {
	var out Result
	grants, err := showGrants(ctx, db)
	if err != nil {
		return Result{}, err
	}
	revoked, global := false, false
	for _, g := range grants {
		u := strings.ToUpper(strings.TrimSpace(g))
		revoked = revoked || revokesSelect(u)
		global = global || selectOnEverything(u)
		// A role's grant names no object: GRANT `r`@`%` TO `u`@`%`.
		if strings.HasPrefix(u, "GRANT ") && !strings.Contains(u, " ON ") {
			out.Role = true
		}
	}
	if global && !revoked {
		// Asked of the server too: a database nobody has made. MySQL says
		// 1049 (unknown database) there, MariaDB 1146 (measured).
		ok, unknown, err := readable(ctx, db, newProbeSchema())
		if err != nil {
			return Result{}, err
		}
		if ok || unknown {
			return Result{All: true, Role: out.Role}, nil
		}
	}
	rows, err := db.QueryContext(ctx, "SELECT SCHEMA_NAME FROM information_schema.SCHEMATA ORDER BY SCHEMA_NAME")
	if err != nil {
		return Result{}, fmt.Errorf("cannot list the databases: %w", err)
	}
	var names []string
	for rows.Next() {
		var s string
		if err := rows.Scan(&s); err != nil {
			rows.Close()
			return Result{}, fmt.Errorf("cannot list the databases: %w", err)
		}
		if !systemSchemas[strings.ToLower(s)] {
			names = append(names, s)
		}
	}
	if err := rows.Close(); err != nil {
		return Result{}, fmt.Errorf("cannot list the databases: %w", err)
	}
	if err := rows.Err(); err != nil {
		return Result{}, fmt.Errorf("cannot list the databases: %w", err)
	}
	for _, s := range names {
		ok, gone, err := readable(ctx, db, s)
		switch {
		case err != nil:
			return Result{}, err
		case gone:
		case !ok:
			out.Unreadable = append(out.Unreadable, s)
		case strings.Contains(s, ",") || strings.TrimSpace(s) != s:
			out.Unlisted = append(out.Unlisted, s)
		default:
			out.Schemas = append(out.Schemas, s)
		}
	}
	return out, nil
}

// selectOnEverything says whether a SHOW GRANTS line, upper-cased, grants
// SELECT (or every privilege) on *.*.
func selectOnEverything(line string) bool {
	privs, rest, ok := strings.Cut(strings.TrimPrefix(line, "GRANT "), " ON *.* TO ")
	if !ok || !strings.HasPrefix(line, "GRANT ") || rest == "" {
		return false
	}
	for p := range strings.SplitSeq(privs, ",") {
		switch strings.TrimSpace(p) {
		case "SELECT", "ALL", "ALL PRIVILEGES":
			return true
		}
	}
	return false
}

// revokesSelect says whether a SHOW GRANTS line, upper-cased, is a partial
// revoke that takes SELECT (or every privilege) back somewhere.
func revokesSelect(line string) bool {
	privs, _, ok := strings.Cut(strings.TrimPrefix(line, "REVOKE "), " ON ")
	if !ok || !strings.HasPrefix(line, "REVOKE ") {
		return false
	}
	for p := range strings.SplitSeq(privs, ",") {
		switch strings.TrimSpace(p) {
		case "SELECT", "ALL", "ALL PRIVILEGES":
			return true
		}
	}
	return false
}

// showGrants is SHOW GRANTS for the account itself.
func showGrants(ctx context.Context, db *sql.DB) ([]string, error) {
	rows, err := db.QueryContext(ctx, "SHOW GRANTS FOR CURRENT_USER()")
	if err != nil {
		return nil, fmt.Errorf("cannot read the account's grants: %w", err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var g string
		if err := rows.Scan(&g); err != nil {
			return nil, fmt.Errorf("cannot read the account's grants: %w", err)
		}
		out = append(out, g)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("cannot read the account's grants: %w", err)
	}
	return out, nil
}

// newProbeSchema is a database name nobody has made.
func newProbeSchema() string {
	var b [6]byte
	_, _ = rand.Read(b[:])
	return "dbtrail_probe_" + hex.EncodeToString(b[:])
}
