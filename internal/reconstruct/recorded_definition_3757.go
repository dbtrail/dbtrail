package reconstruct

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"reflect"
	"regexp"
	"strings"

	mysqldriver "github.com/go-sql-driver/mysql"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/query"
)

// A snapshot update keeps the CREATE TABLE of the table's base file unless a
// column changes (#3520), so after an ALTER TABLE that changes no column (an
// index, a default, a foreign key) every reader of the copy (a restore, a
// drill, an export) gets the definition of the last full read. Capture reads
// SHOW CREATE TABLE after each ALTER TABLE and RENAME TABLE it records, and
// the binlog position right after that read (#3757, streamrun's
// table_definition_3757.go); recordedDefinition is what lets an update store
// it.
//
// The text was read when capture reached the statement, which can be long
// after the statement ran when capture is behind: it then holds the changes up
// to the read position, not only the statement's. So it is used only when it
// cannot be wrong about anything the rows depend on, and is late at worst:
//
//   - The newest recorded statement of the table inside the update's window,
//     placed by binlog position (after the snapshot's anchor, at or before
//     the cut), is the one whose text is used. Every statement the window
//     holds must have a position in the anchor's sequence, or the newest
//     cannot be told.
//   - No other statement of the table is recorded after it and at or before
//     its read position: such a statement may be in the text (a later
//     change, or another table that took the name), and is the next update's.
//   - Capture has saved its position at or past the read position, so every
//     statement up to there is on record (the row is written before the
//     position is saved).
//   - Its columns are the ones the update publishes, in the same order, with
//     the same types: a statement the parser records no row for (a standalone
//     CREATE INDEX, a change made with sql_log_bin=0) can still be in the
//     text, and must not change the rows' shape.
//
// Anything else keeps the definition the table has, as before.

// recordedDefinitionRow is one schema_changes row of the table with what
// capture recorded with it.
type recordedDefinitionRow struct {
	windowDDL
	Definition sql.NullString
	ReadAt     query.BinlogPos
}

// recordedDefinition returns the definition capture recorded for schema.table
// that this update publishes in place of createSQL, where it was recorded,
// and why none is when one was recorded but is not used ("" when nothing
// applies: no row in the window, an index or a run with no positions, the
// same text).
func recordedDefinition(ctx context.Context, db *sql.DB, schema, table, createSQL string, w DDLWindow) (text, at, why string) {
	if strings.TrimSpace(createSQL) == "" || w.Anchor == nil || w.Cut == nil {
		return "", "", ""
	}
	rows, err := loadRecordedDefinitions(ctx, db, schema, table, w)
	switch {
	case errors.Is(err, errSchemaChangesMissing):
		return "", "", ""
	case err != nil:
		return "", "", "the recorded schema changes could not be read: " + err.Error()
	}
	plain := make([]windowDDL, len(rows))
	for i, r := range rows {
		plain[i] = r.windowDDL
	}
	if w, err = windowWithUsableMark(ctx, db, plain, w); err != nil {
		return "", "", "the snapshot's DDL mark could not be checked: " + err.Error()
	}
	newest, why := newestPlacedDefinition(rows, w)
	if newest == nil || why != "" {
		return "", "", why
	}
	at = newest.at()
	if !newest.Definition.Valid || newest.ReadAt.File == "" || newest.ReadAt.Pos == 0 {
		return "", at, fmt.Sprintf("capture recorded no definition with the newest schema change of the table (%s %s)", newest.Type, at)
	}
	stmt := query.BinlogPos{File: newest.File, Pos: newest.Pos}
	if !sameBinlogSequence(newest.ReadAt.File, stmt.File) || !stmt.AtOrBefore(newest.ReadAt) {
		return "", at, fmt.Sprintf("the definition was read at %s:%d, which is not after the statement", newest.ReadAt.File, newest.ReadAt.Pos)
	}
	for _, r := range rows {
		if !r.hasPos() || !sameBinlogSequence(r.File, stmt.File) {
			continue
		}
		p := query.BinlogPos{File: r.File, Pos: r.Pos}
		if p.AtOrBefore(stmt) || !p.AtOrBefore(newest.ReadAt) {
			continue
		}
		return "", at, fmt.Sprintf("another schema change of the table (%s %s) is recorded before the definition was read; the next update can use the one read after it", r.Type, r.at())
	}
	st, why := readCaptureState(ctx, db)
	if why != "" {
		return "", at, why
	}
	if !sameBinlogSequence(st.pos.File, newest.ReadAt.File) || !newest.ReadAt.AtOrBefore(st.pos) {
		return "", at, fmt.Sprintf("capture has not saved a position past %s:%d, where the definition was read, so a schema change before it may not be on record yet",
			newest.ReadAt.File, newest.ReadAt.Pos)
	}
	def := newest.Definition.String
	if why := sameColumns(def, createSQL, table); why != "" {
		return "", at, why
	}
	out, same, ok := spliceDefinition(createSQL, def, table)
	switch {
	case !ok:
		return "", at, "the recorded definition cannot be written the way a schema file holds one"
	case same:
		return "", "", ""
	}
	return out, at, ""
}

// createStatementRe finds where the CREATE TABLE statement starts in a schema
// file: mydumper writes session settings before it (SET NAMES, ...).
var createStatementRe = regexp.MustCompile(`(?im)^[ \t]*CREATE[ \t]+TABLE[ \t]`)

// spliceDefinition is createSQL, the table's schema file as the backup holds
// it, with its CREATE TABLE statement replaced by def written the way a schema
// file holds one (schemaFileCreate: the name in backticks, ";" at the end),
// so what a restore loads around it (the session's character set, ...) stays
// as it was. same is true when the two statements differ in AUTO_INCREMENT
// alone; ok is false when def cannot be written so.
func spliceDefinition(createSQL, def, table string) (out string, same, ok bool) {
	stmt, ok := schemaFileCreate(def, table)
	if !ok {
		return "", false, false
	}
	head, old := "", createSQL
	if loc := createStatementRe.FindStringIndex(createSQL); loc != nil {
		head, old = createSQL[:loc[0]], createSQL[loc[0]:]
	}
	if norm, ok := schemaFileCreate(old, table); ok {
		old = norm
	}
	return head + stmt, withoutAutoIncrement(old) == withoutAutoIncrement(stmt), true
}

// newestPlacedDefinition is the window's newest row by binlog position, the
// last one recorded when a statement was recorded more than once (a capture
// that read it again after a restart). nil when the window holds no row.
func newestPlacedDefinition(rows []recordedDefinitionRow, w DDLWindow) (*recordedDefinitionRow, string) {
	var newest *recordedDefinitionRow
	for i := range rows {
		r := &rows[i]
		if w.place(r.destructiveDDL) == ddlOutside {
			continue
		}
		if !r.hasPos() || !sameBinlogSequence(r.File, w.Anchor.File) {
			return nil, fmt.Sprintf("a schema change of the table in the window (%s %s) has no binlog position in the snapshot's sequence, so the newest one cannot be told", r.Type, r.at())
		}
		p := query.BinlogPos{File: r.File, Pos: r.Pos}
		if p.AtOrBefore(*w.Anchor) || !p.AtOrBefore(*w.Cut) {
			// Placed by time alone: its rows are another update's.
			continue
		}
		if newest == nil || (query.BinlogPos{File: newest.File, Pos: newest.Pos}).AtOrBefore(p) {
			newest = r
		}
	}
	return newest, ""
}

// loadRecordedDefinitions reads the table's rows, and the rows with no schema
// (before #1435), with what capture recorded with them. It runs for every
// table of every update, so it matches names the way loadDestructiveDDLs does,
// which idx_schema_table serves, not by LOWER(): the column's collation folds
// case already, and a row too many can only keep the definition the table
// has. An index from before #3757 has no such columns, and records nothing.
func loadRecordedDefinitions(ctx context.Context, db *sql.DB, schema, table string, w DDLWindow) ([]recordedDefinitionRow, error) {
	rows, err := db.QueryContext(ctx, `SELECT id, detected_at, binlog_file, binlog_pos, schema_name, table_name,
			ddl_type, ddl_query, snapshot_id, detected_at > ?, detected_at <= ?,
			table_definition, definition_read_file, definition_read_pos
		FROM schema_changes
		WHERE (schema_name = ? OR schema_name = '') AND table_name = ?
		ORDER BY id`, w.Since, w.Until, schema, table)
	if err != nil {
		var me *mysqldriver.MySQLError
		if errors.As(err, &me) && (me.Number == 1146 || me.Number == 1054) {
			return nil, errSchemaChangesMissing
		}
		return nil, err
	}
	defer rows.Close()
	var out []recordedDefinitionRow
	for rows.Next() {
		var r recordedDefinitionRow
		var file, readFile sql.NullString
		var pos, readPos sql.NullInt64
		if err := rows.Scan(&r.ID, &r.DetectedAt, &file, &pos, &r.Schema, &r.Table,
			&r.Type, &r.Query, &r.SnapshotID, &r.AfterSince, &r.AtOrBeforeUntil,
			&r.Definition, &readFile, &readPos); err != nil {
			return nil, err
		}
		r.File = file.String
		if pos.Valid && pos.Int64 > 0 {
			r.Pos = uint64(pos.Int64)
		}
		r.ReadAt.File = readFile.String
		if readPos.Valid && readPos.Int64 > 0 {
			r.ReadAt.Pos = uint64(readPos.Int64)
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// sameColumns says why def cannot stand for createSQL's rows, "" when it can:
// the same table, and the same columns in the same order with the same types
// and attributes (defaults aside, which change no stored value).
func sameColumns(def, createSQL, table string) string {
	name, ok := createdTableName(def)
	if !ok || !strings.EqualFold(name, table) {
		return fmt.Sprintf("the recorded definition is not a CREATE TABLE of %s", table)
	}
	got, err := baseline.ParseSchemaText(def)
	if err != nil {
		return "the recorded definition could not be read: " + err.Error()
	}
	want, err := baseline.ParseSchemaText(createSQL)
	if err != nil {
		return "the snapshot's definition could not be read: " + err.Error()
	}
	if len(got) != len(want) {
		return fmt.Sprintf("the recorded definition has %d columns and the snapshot %d: it holds a later change of a column, and the next full read brings it", len(got), len(want))
	}
	for i := range got {
		g, w := got[i], want[i]
		g.ParquetType, w.ParquetType = nil, nil
		if !reflect.DeepEqual(g, w) {
			return fmt.Sprintf("column %d of the recorded definition (%s) differs from the snapshot's (%s): it holds a later change of a column, and the next full read brings it", i+1, got[i].Name, want[i].Name)
		}
	}
	return ""
}

var (
	createdTableRe  = regexp.MustCompile("(?is)^\\s*CREATE\\s+TABLE\\s+`((?:[^`]|``)+)`")
	autoIncrementRe = regexp.MustCompile(`(?i)\s+AUTO_INCREMENT=\d+`)
)

// createdTableName is the name a CREATE TABLE text creates, as SHOW CREATE
// TABLE and mydumper write it (backquoted, without the schema).
func createdTableName(def string) (string, bool) {
	m := createdTableRe.FindStringSubmatch(def)
	if m == nil {
		return "", false
	}
	return strings.ReplaceAll(m[1], "``", "`"), true
}

// withoutAutoIncrement drops the table option the server moves with every
// insert: a text that differs from another only there defines the same table.
func withoutAutoIncrement(def string) string {
	return strings.TrimSpace(autoIncrementRe.ReplaceAllString(def, ""))
}

// definitionIf is def when a recorded definition was taken (at is not ""),
// else "": a table delta rewrites only for one.
func definitionIf(at, def string) string {
	if at == "" {
		return ""
	}
	return def
}
