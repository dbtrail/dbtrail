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
	"regexp"
	"strings"
	"sync"

	"github.com/go-sql-driver/mysql"
)

// Result is what an account can read on a source.
type Result struct {
	// All: SHOW GRANTS says the account holds SELECT on *.*, a database
	// nobody made answers as readable, and no partial revoke takes SELECT
	// back from a database that is recorded: it reads every database, those
	// made later included. Its server records every database, as a server
	// added with no databases named always did. On MySQL SHOW GRANTS shows
	// the privileges of a role active on login, so SELECT on *.* through one
	// is All (measured on 8.0 and 8.4); MariaDB's names only the role, so
	// there it is a list (11.4). SELECT by a pattern such as `%` is never
	// All: it could be any pattern a probe name happens to match.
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
	// Account is the account SHOW GRANTS names after TO, quoted as the server
	// writes it (`dbtrail`@`%`), so a GRANT built with it runs as written:
	// the DSN knows the user and not the host part. "" when no line names it.
	Account string
}

// probePrefix starts the name of the table every probe of one Find reads,
// followed by a random suffix made for that Find: a real table with a fixed
// name, readable alone (SELECT on that table only), would answer "readable"
// for its whole database.
const probePrefix = "dbtrail_readable_probe_"

// ProbeConns is how many probes run at once, and the connections the
// caller's pool should allow (consoleapp sets both from it). Each is one round trip, so a
// source far away with thousands of databases would take minutes one at a
// time: at 20 ms, 1500 databases is the 30 s the console gives the question.
// Four, as the PostgreSQL copy's reads: an account with a low
// MAX_USER_CONNECTIONS refuses more (Error 1226), and Find then goes on one
// at a time on a single connection.
const ProbeConns = 4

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
func readable(ctx context.Context, db querier, schema, table string) (ok, gone bool, err error) {
	q := "SELECT 1 FROM " + quote(schema) + "." + quote(table) + " LIMIT 0"
	rows, qerr := db.QueryContext(ctx, q)
	if qerr == nil {
		rows.Close()
	}
	switch errorNumber(qerr) {
	case 0, 1146, 1356: // read, no such table, or a broken view of that name: SELECT is there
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
	table := probePrefix + randomHex()
	grants, err := showGrants(ctx, db)
	if err != nil {
		return Result{}, err
	}
	revoked, global := false, false
	for _, g := range grants {
		u := strings.ToUpper(strings.TrimSpace(g))
		if out.Account == "" {
			out.Account = grantAccount(g)
		}
		revoked = revoked || revokesSelect(g)
		global = global || selectOnEverything(u)
		// A role's grant names no object: GRANT `r`@`%` TO `u`@`%`.
		if strings.HasPrefix(u, "GRANT ") && !strings.Contains(u, " ON ") {
			out.Role = true
		}
	}
	if global && !revoked {
		// Asked of the server too: a database nobody has made. MySQL says
		// 1049 (unknown database) there, MariaDB 1146 (measured).
		ok, unknown, err := readable(ctx, db, "dbtrail_probe_"+randomHex(), table)
		if err != nil {
			return Result{}, err
		}
		if ok || unknown {
			return Result{All: true, Role: out.Role, Account: out.Account}, nil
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
		// Exact, as the copy's own exclusion: a user database named SYS or
		// Mysql is recorded like any other.
		if !systemSchemas[s] {
			names = append(names, s)
		}
	}
	if err := rows.Close(); err != nil {
		return Result{}, fmt.Errorf("cannot list the databases: %w", err)
	}
	if err := rows.Err(); err != nil {
		return Result{}, fmt.Errorf("cannot list the databases: %w", err)
	}
	answers, err := probeAll(ctx, db, names, table)
	if tooManyConnections(err) {
		answers, err = probeOneByOne(ctx, db, names, table)
	}
	if err != nil {
		return Result{}, err
	}
	for i, s := range names {
		switch a := answers[i]; {
		case a.gone:
		case !a.ok:
			out.Unreadable = append(out.Unreadable, s)
		case strings.Contains(s, ",") || strings.TrimSpace(s) != s:
			out.Unlisted = append(out.Unlisted, s)
		default:
			out.Schemas = append(out.Schemas, s)
		}
	}
	return out, nil
}

type probeAnswer struct{ ok, gone bool }

// querier is a pool or one connection of it.
type querier interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
}

// tooManyConnections says the source refused another connection: the
// account's MAX_USER_CONNECTIONS (1226) or max_user_connections (1203), or
// the server's max_connections (1040).
func tooManyConnections(err error) bool {
	switch errorNumber(err) {
	case 1226, 1203, 1040:
		return true
	}
	return false
}

// probeOneByOne probes every name in turn on one connection: what is left
// for an account that may not open more.
func probeOneByOne(ctx context.Context, db *sql.DB, names []string, table string) ([]probeAnswer, error) {
	conn, err := db.Conn(ctx)
	if err != nil {
		return nil, fmt.Errorf("cannot tell which databases can be read: %w", err)
	}
	defer conn.Close()
	answers := make([]probeAnswer, len(names))
	for i, s := range names {
		ok, gone, err := readable(ctx, conn, s, table)
		if err != nil {
			return nil, err
		}
		answers[i] = probeAnswer{ok: ok, gone: gone}
	}
	return answers, nil
}

// probeAll probes every name, ProbeConns at a time, and answers in the order
// of names. The first error stops what is still to start and is returned, as
// is a context that ends before every name was probed.
func probeAll(ctx context.Context, db *sql.DB, names []string, table string) ([]probeAnswer, error) {
	answers := make([]probeAnswer, len(names))
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var (
		wg       sync.WaitGroup
		mu       sync.Mutex
		firstErr error
	)
	sem := make(chan struct{}, ProbeConns)
	launched := 0
launch:
	for i, s := range names {
		if ctx.Err() != nil {
			break
		}
		select {
		case sem <- struct{}{}:
		case <-ctx.Done():
			break launch
		}
		launched++
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer func() { <-sem }()
			ok, gone, err := readable(ctx, db, s, table)
			if err != nil {
				mu.Lock()
				if firstErr == nil {
					firstErr = err
				}
				mu.Unlock()
				cancel()
				return
			}
			answers[i] = probeAnswer{ok: ok, gone: gone}
		}()
	}
	wg.Wait()
	if firstErr != nil {
		return nil, firstErr
	}
	// A name never probed must not read as "not readable".
	if launched < len(names) {
		return nil, fmt.Errorf("cannot tell which databases can be read: %d of %d were not asked: %w", len(names)-launched, len(names), context.Cause(ctx))
	}
	return answers, nil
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

// revokesSelect says whether a SHOW GRANTS line, as the server wrote it, is
// a partial revoke that takes SELECT (or every privilege) back somewhere
// that is recorded. One on a system schema (REVOKE SELECT ON mysql.*, which
// the least-privilege setup suggests) changes nothing: those are never
// recorded. The schema is read from the line as written and compared
// exactly: `Mysql` or `mysql.x` is a user database like any other.
func revokesSelect(line string) bool {
	line = strings.TrimSpace(line)
	upper := strings.ToUpper(line)
	if !strings.HasPrefix(upper, "REVOKE ") {
		return false
	}
	// The privileges are ASCII keywords, so an offset in upper is one in line.
	on := strings.Index(upper, " ON ")
	if on < 0 {
		return false
	}
	privs := upper[len("REVOKE "):on]
	if db, ok := schemaOf(line[on+len(" ON "):]); ok && systemSchemas[db] {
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

// schemaOf reads the schema of a grant's object (`db`.*, "db".*, db.*): the
// quoted name with its doubled quotes undone, followed by a dot.
func schemaOf(object string) (string, bool) {
	if object == "" {
		return "", false
	}
	if q := object[0]; q == '`' || q == '"' {
		var b strings.Builder
		for i := 1; i < len(object); i++ {
			if object[i] != q {
				b.WriteByte(object[i])
				continue
			}
			if i+1 < len(object) && object[i+1] == q {
				b.WriteByte(q)
				i++
				continue
			}
			return b.String(), i+1 < len(object) && object[i+1] == '.'
		}
		return "", false
	}
	db, _, ok := strings.Cut(object, ".")
	return db, ok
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

// randomHex makes the random part of a probe's names.
func randomHex() string {
	var b [6]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

// accountRE is the account a GRANT or REVOKE line names: `user`@`host` as
// MySQL and MariaDB print it, or 'user'@'host', with the quote doubled
// inside a name.
var accountRE = regexp.MustCompile("\\s(?:TO|FROM)\\s+(`(?:[^`]|``)*`@`(?:[^`]|``)*`|'(?:[^']|'')*'@'(?:[^']|'')*')")

// grantAccount is the account a SHOW GRANTS line grants to (or revokes
// from): the last one the line names, since a role membership names the role
// first. "" when the line names none this can read. Nothing after the account
// (MariaDB's IDENTIFIED BY PASSWORD, WITH GRANT OPTION) is kept.
func grantAccount(line string) string {
	m := accountRE.FindAllStringSubmatch(line, -1)
	if len(m) == 0 {
		return ""
	}
	return m[len(m)-1][1]
}
