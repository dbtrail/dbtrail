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
}

// probePrefix starts the name of the table every probe of one Find reads,
// followed by a random suffix made for that Find: a real table with a fixed
// name, readable alone (SELECT on that table only), would answer "readable"
// for its whole database.
const probePrefix = "dbtrail_readable_probe_"

// probeConns is how many probes run at once. Each is one round trip, so a
// source far away with thousands of databases would take minutes one at a
// time: at 20 ms, 1500 databases is the 30 s the console gives the question.
const probeConns = 8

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
func readable(ctx context.Context, db *sql.DB, schema, table string) (ok, gone bool, err error) {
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
		ok, unknown, err := readable(ctx, db, "dbtrail_probe_"+randomHex(), table)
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
	answers, err := probeAll(ctx, db, names, table)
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

// probeAll probes every name, probeConns at a time, and answers in the order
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
	sem := make(chan struct{}, probeConns)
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

// revokesSelect says whether a SHOW GRANTS line, upper-cased, is a partial
// revoke that takes SELECT (or every privilege) back somewhere that is
// recorded. One on a system schema (REVOKE SELECT ON mysql.*, which the
// least-privilege setup suggests) changes nothing: those are never recorded.
func revokesSelect(line string) bool {
	privs, object, ok := strings.Cut(strings.TrimPrefix(line, "REVOKE "), " ON ")
	if !ok || !strings.HasPrefix(line, "REVOKE ") {
		return false
	}
	if db, _, ok := strings.Cut(object, "."); ok && systemSchemas[strings.ToLower(strings.Trim(db, "`\""))] {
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

// randomHex makes the random part of a probe's names.
func randomHex() string {
	var b [6]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}
