package streamrun

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/go-sql-driver/mysql"

	"github.com/dbtrail/dbtrail/internal/config"
	"github.com/dbtrail/dbtrail/internal/parser"
)

// An ALTER TABLE that changes no column (an index, a default, a foreign key)
// is neither refused nor applied by a snapshot update, so a copy kept the
// table's CREATE TABLE of its last full read (#3757). Capture reads the
// definition when it reads the statement, with the source's binlog position
// right after, and records both on the statement's schema_changes row; a
// snapshot update can then store the definition when no other change of the
// table falls between the statement and that position.

// tableDefinitionTimeout bounds the two reads: they run inside the DDL hook,
// which holds the parser, and SHOW CREATE TABLE waits behind a metadata lock
// another ALTER of the table holds.
const tableDefinitionTimeout = 10 * time.Second

// tableDefinition is one read: the text and the position after it.
type tableDefinition struct {
	text string
	file string
	pos  uint64
}

// readTableDefinition reads SHOW CREATE TABLE schema.table from the source,
// then the source's current binlog position. ok is false, with no error, when
// there is nothing to record: the table is gone (renamed or dropped by a later
// statement capture has not read yet) or the name is a view.
func readTableDefinition(ctx context.Context, db *sql.DB, schema, table string) (d tableDefinition, ok bool, err error) {
	ctx, cancel := context.WithTimeout(ctx, tableDefinitionTimeout)
	defer cancel()
	rows, err := db.QueryContext(ctx, "SHOW CREATE TABLE "+quoteName(schema)+"."+quoteName(table))
	var me *mysql.MySQLError
	if errors.As(err, &me) && me.Number == 1146 {
		return tableDefinition{}, false, nil
	}
	if err != nil {
		return tableDefinition{}, false, fmt.Errorf("SHOW CREATE TABLE %s.%s: %w", schema, table, err)
	}
	cols, err := rows.Columns()
	if err != nil {
		rows.Close()
		return tableDefinition{}, false, fmt.Errorf("SHOW CREATE TABLE %s.%s: %w", schema, table, err)
	}
	// A view answers with View, Create View, character_set_client,
	// collation_connection.
	if len(cols) != 2 || !strings.EqualFold(cols[0], "Table") {
		rows.Close()
		return tableDefinition{}, false, nil
	}
	if !rows.Next() {
		err := rows.Err()
		rows.Close()
		if err == nil {
			err = errors.New("no row")
		}
		return tableDefinition{}, false, fmt.Errorf("SHOW CREATE TABLE %s.%s: %w", schema, table, err)
	}
	var name string
	if err := rows.Scan(&name, &d.text); err != nil {
		rows.Close()
		return tableDefinition{}, false, fmt.Errorf("SHOW CREATE TABLE %s.%s: %w", schema, table, err)
	}
	rows.Close()
	// After the read: any change the text holds is then before this position.
	file, pos, err := config.CurrentBinlogPositionContext(ctx, db)
	if err != nil {
		return tableDefinition{}, false, fmt.Errorf("read the binlog position after SHOW CREATE TABLE %s.%s: %w", schema, table, err)
	}
	d.file, d.pos = file, uint64(pos)
	return d, true, nil
}

func quoteName(name string) string {
	return "`" + strings.ReplaceAll(name, "`", "``") + "`"
}

// definitionRecorder reads and records the definition after an ALTER TABLE of
// a table capture follows. Failures are said and change nothing: capture must
// not stop for it, and a row without a definition reads as before #3757.
type definitionRecorder struct {
	sourceDB *sql.DB
	indexDB  *sql.DB
	read     func(ctx context.Context, db *sql.DB, schema, table string) (tableDefinition, bool, error)
	record   func(db *sql.DB, ev parser.Event, definition, file string, pos uint64) error
}

// readFor is the read for ev, before its schema_changes row is written;
// ok false means nothing to record. followed reports whether capture follows
// the table (it is in the snapshot the DDL just took).
func (r definitionRecorder) readFor(ev parser.Event, followed bool) (tableDefinition, bool) {
	if ev.DDLType != parser.DDLAlterTable || ev.Schema == "" || ev.Table == "" || !followed {
		return tableDefinition{}, false
	}
	d, ok, err := r.read(context.Background(), r.sourceDB, ev.Schema, ev.Table)
	if err != nil {
		slog.Warn("could not read the table's definition after an ALTER TABLE; a snapshot update keeps the definition it has until the next full read of the table",
			"schema", ev.Schema, "table", ev.Table, "pos", ev.EndPos, "error", err)
		return tableDefinition{}, false
	}
	return d, ok
}

// store writes d on ev's schema_changes row, which must exist by now.
func (r definitionRecorder) store(ev parser.Event, d tableDefinition) {
	if err := r.record(r.indexDB, ev, d.text, d.file, d.pos); err != nil {
		slog.Warn("could not record the table's definition read after an ALTER TABLE; a snapshot update keeps the definition it has until the next full read of the table",
			"schema", ev.Schema, "table", ev.Table, "pos", ev.EndPos, "error", err)
	}
}
