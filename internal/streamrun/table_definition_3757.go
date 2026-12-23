package streamrun

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"database/sql/driver"

	"github.com/go-sql-driver/mysql"

	"github.com/dbtrail/dbtrail/internal/config"
	"github.com/dbtrail/dbtrail/internal/parser"
)

// An ALTER TABLE that changes no column (an index, a default, a foreign key)
// is neither refused nor applied by a snapshot update, so a copy kept the
// table's CREATE TABLE of its last full read (#3757). Capture reads the
// definition when it reads the statement, with the source's binlog position
// right after, and records both on the statement's schema_changes row, for a
// snapshot update to store.
//
// What the text can hold that the statement did not do: a change made after
// it, when capture is behind the source. A later ALTER or RENAME is on record
// between the statement and the read position; a standalone CREATE INDEX or
// DROP INDEX is not (the parser records no row for it), nor is a change
// written with sql_log_bin=0. A reader therefore uses the text only where its
// columns are the table's at the copy's cut, so what can be ahead is an
// index, a default or a key, never the rows' shape.

// tableDefinitionTimeout bounds every read of one statement: they run inside
// the DDL hook, which holds the parser, and SHOW CREATE TABLE waits behind a
// metadata lock another ALTER of the table holds. What is left of it goes to
// the server as lock_wait_timeout (whole seconds, rounded up), so a read the
// client gave up on does not stay queued there for long: the driver cancels
// by closing the socket, without KILL QUERY.
const tableDefinitionTimeout = 10 * time.Second

// tableDefinition is one read: which table, the text and the position after.
type tableDefinition struct {
	schema, table string
	text          string
	file          string
	pos           uint64
}

// readTableDefinition reads SHOW CREATE TABLE schema.table from the source,
// then the source's current binlog position, on a connection of its own that
// is discarded after. skip is why there is nothing to record, with no error:
// the table is gone (renamed or dropped by a later statement capture has not
// read yet) or the name is a view.
func readTableDefinition(ctx context.Context, db *sql.DB, schema, table string) (d tableDefinition, skip string, err error) {
	ctx, cancel := context.WithTimeout(ctx, tableDefinitionTimeout)
	defer cancel()
	conn, err := db.Conn(ctx)
	if err != nil {
		return tableDefinition{}, "", fmt.Errorf("connect to read %s.%s: %w", schema, table, err)
	}
	defer func() {
		// The session's lock_wait_timeout stays with the connection: never
		// hand it back to the pool.
		_ = conn.Raw(func(any) error { return driver.ErrBadConn })
		conn.Close()
	}()
	if _, err := conn.ExecContext(ctx, fmt.Sprintf("SET SESSION lock_wait_timeout = %d", lockWaitSeconds(ctx))); err != nil {
		return tableDefinition{}, "", fmt.Errorf("bound the read of %s.%s: %w", schema, table, err)
	}
	rows, err := conn.QueryContext(ctx, "SHOW CREATE TABLE "+quoteName(schema)+"."+quoteName(table))
	var me *mysql.MySQLError
	if errors.As(err, &me) && me.Number == 1146 {
		return tableDefinition{}, "the table no longer exists on the source (renamed or dropped by a later statement)", nil
	}
	if err != nil {
		return tableDefinition{}, "", fmt.Errorf("SHOW CREATE TABLE %s.%s: %w", schema, table, err)
	}
	cols, err := rows.Columns()
	if err != nil {
		rows.Close()
		return tableDefinition{}, "", fmt.Errorf("SHOW CREATE TABLE %s.%s: %w", schema, table, err)
	}
	// A view answers with View, Create View, character_set_client,
	// collation_connection.
	if len(cols) != 2 || !strings.EqualFold(cols[0], "Table") {
		rows.Close()
		return tableDefinition{}, "the name is a view now", nil
	}
	if !rows.Next() {
		err := rows.Err()
		rows.Close()
		if err == nil {
			err = errors.New("no row")
		}
		return tableDefinition{}, "", fmt.Errorf("SHOW CREATE TABLE %s.%s: %w", schema, table, err)
	}
	var name string
	if err := rows.Scan(&name, &d.text); err != nil {
		rows.Close()
		return tableDefinition{}, "", fmt.Errorf("SHOW CREATE TABLE %s.%s: %w", schema, table, err)
	}
	rows.Close()
	// After the read, on the same connection and so the same server: any
	// change the text holds is then before this position.
	file, pos, err := config.CurrentBinlogPositionConn(ctx, conn)
	if err != nil {
		return tableDefinition{}, "", fmt.Errorf("read the binlog position after SHOW CREATE TABLE %s.%s: %w", schema, table, err)
	}
	d.schema, d.table, d.file, d.pos = schema, table, file, uint64(pos)
	return d, "", nil
}

// lockWaitSeconds is what is left of ctx's deadline in whole seconds,
// rounded up, at least 1 and at most tableDefinitionTimeout.
func lockWaitSeconds(ctx context.Context) int {
	left := tableDefinitionTimeout
	if dl, ok := ctx.Deadline(); ok {
		left = min(left, time.Until(dl))
	}
	return max(1, int((left+time.Second-1)/time.Second))
}

func quoteName(name string) string {
	return "`" + strings.ReplaceAll(name, "`", "``") + "`"
}

// definitionRecorder reads and records the definition of each table a DDL
// leaves defined: the table of an ALTER TABLE, and each table a RENAME TABLE
// gives a name to (an online schema change tool builds the new table under
// another name and swaps it in with a rename). Failures are said and change
// nothing: capture must not stop for it, and a row without a definition reads
// as before #3757.
type definitionRecorder struct {
	sourceDB *sql.DB
	indexDB  *sql.DB
	read     func(ctx context.Context, db *sql.DB, schema, table string) (tableDefinition, string, error)
	record   func(db *sql.DB, ev parser.Event, schema, table, definition, file string, pos uint64) error
}

// definedBy is the tables ev leaves defined, before any filter.
func definedBy(ev parser.Event) [][2]string {
	switch ev.DDLType {
	case parser.DDLAlterTable:
		return [][2]string{{ev.Schema, ev.Table}}
	case parser.DDLRenameTable:
		// DDLTables holds the pairs in order: old, new, old, new.
		var out [][2]string
		seen := map[[2]string]bool{}
		for i := 1; i < len(ev.DDLTables); i += 2 {
			n := [2]string{ev.DDLTables[i].Schema, ev.DDLTables[i].Table}
			if !seen[n] {
				seen[n] = true
				out = append(out, n)
			}
		}
		return out
	}
	return nil
}

// readFor reads, before ev's schema_changes rows are written, the definition
// of each table ev leaves defined that capture follows (followed: in its
// filters and in the snapshot the DDL just took; why is said when a table
// in the filters is not followed, which is how an ALTER TABLE ... RENAME TO
// shows: the snapshot after it has the new name only). One deadline covers every
// read of the statement, so a RENAME of many tables holds the parser for
// tableDefinitionTimeout at most; the tables left when it passes are said.
func (r definitionRecorder) readFor(ctx context.Context, ev parser.Event, followed func(schema, table string) (ok bool, why string)) []tableDefinition {
	ctx, cancel := context.WithTimeout(ctx, tableDefinitionTimeout)
	defer cancel()
	var out []tableDefinition
	var left []string
	for _, n := range definedBy(ev) {
		if n[0] == "" || n[1] == "" {
			continue
		}
		if ok, why := followed(n[0], n[1]); !ok {
			if why != "" {
				slog.Info("no table definition recorded for a schema change",
					"schema", n[0], "table", n[1], "ddl_type", ev.DDLType, "pos", ev.EndPos, "reason", why)
			}
			continue
		}
		if ctx.Err() != nil {
			left = append(left, n[0]+"."+n[1])
			continue
		}
		d, skip, err := r.read(ctx, r.sourceDB, n[0], n[1])
		switch {
		case err != nil:
			slog.Warn("could not read the table's definition after a schema change; a snapshot update keeps the definition it has until the next full read of the table",
				"schema", n[0], "table", n[1], "ddl_type", ev.DDLType, "pos", ev.EndPos, "error", err)
		case skip != "":
			slog.Info("no table definition recorded for a schema change",
				"schema", n[0], "table", n[1], "ddl_type", ev.DDLType, "pos", ev.EndPos, "reason", skip)
		default:
			out = append(out, d)
		}
	}
	if len(left) > 0 {
		slog.Warn("did not read the definitions of these tables after a schema change; a snapshot update keeps the definitions it has until the next full read of each",
			"tables", strings.Join(left, ", "), "ddl_type", ev.DDLType, "pos", ev.EndPos, "why", ctx.Err())
	}
	return out
}

// store writes each definition on its schema_changes row of ev, which must
// exist by now.
func (r definitionRecorder) store(ev parser.Event, defs []tableDefinition) {
	for _, d := range defs {
		if err := r.record(r.indexDB, ev, d.schema, d.table, d.text, d.file, d.pos); err != nil {
			slog.Warn("could not record the table's definition read after a schema change; a snapshot update keeps the definition it has until the next full read of the table",
				"schema", d.schema, "table", d.table, "ddl_type", ev.DDLType, "pos", ev.EndPos, "error", err)
		}
	}
}
