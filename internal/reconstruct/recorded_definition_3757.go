package reconstruct

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"regexp"
	"strconv"
	"strings"
	"time"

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
//   - The newest recorded statement of the table, placed by binlog position
//     after the file's definition floor (definitionFloor) and at or before
//     the cut, is the one whose text is used. The floor is not the file's
//     anchor: an update that leaves a definition out for a passing reason
//     still moves the anchor past the statement, and a later update must
//     find it. Every statement placed there must have a position in the
//     floor's sequence, or the newest cannot be told.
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
// Anything else keeps the definition the table has, as before. A file that
// stores one is written with the statement's position as its floor
// (MetaKeyDefinitionFrom), and every file written from it carries that on.

// recordedDefinitionRow is one schema_changes row of the table with what
// capture recorded with it.
type recordedDefinitionRow struct {
	windowDDL
	// Definition.Valid says the row holds a definition; its text is read
	// for the one row used.
	Definition sql.NullString
	ReadAt     query.BinlogPos
}

// beforeFullRead reports whether the statement ran well before the table's
// last full read: it is in that read's definition already, and its position
// is another numbering's (see recordedDefinition's fullRead), so it neither
// brings a definition nor stands between a statement and its read.
func (r recordedDefinitionRow) beforeFullRead(fullRead time.Time) bool {
	return !fullRead.IsZero() && r.DetectedAt.Before(fullRead.Add(-definitionClockSlack))
}

// recordedDef is a definition capture recorded that an update publishes:
// Text is the schema file to store, At says where it was recorded, and From
// is the statement's position, the file's new definition floor.
type recordedDef struct {
	Text, At, From string
	// Passing, with a reason and no Text, says the reason can go away by
	// itself (capture not past the read yet): a later update may store the
	// definition. Any other reason stays until the table's next schema
	// change or full read.
	Passing bool
	// Fresh, with a reason and no Text, says the statement is one of this
	// update's own window: no earlier update has said the reason yet.
	Fresh bool
	// Same, with no Text and no reason, says the recorded definition was
	// read and is the statement the update already has.
	Same bool
}

// recordedDefinition returns the definition capture recorded for schema.table
// that this update publishes in place of createSQL (Text "" when none), why
// none is when one was recorded but is not used, and err when the index could
// not be read. Nothing applies (all empty) with no row past the floor, a run
// with no cut, an index with no record of definitions, or the same text.
//
// floor is the position after which a recorded definition is not yet in
// createSQL (definitionFloor); nil reads from the window's anchor. Statements
// are placed by position against it, not against the snapshot's DDL mark: a
// definition one update left out for a passing reason (capture not yet past
// its read) is recorded before the next snapshot's mark, and must still be
// found by the update after it.
//
// fullRead is when the table was last read from the source (zero when not
// known). A statement that ran well before it is in that read's definition
// already; one that still sorts past the floor comes from a numbering that
// started over under the same file name (a new source, RESET MASTER), which
// the DDL mark would have left out.
func recordedDefinition(ctx context.Context, db *sql.DB, schema, table, createSQL string, w DDLWindow, floor *query.BinlogPos, fullRead time.Time) (recordedDef, string, error) {
	var none recordedDef
	// Where this update's own events start, kept to tell a statement of
	// this update from one a previous update already said its reason for.
	start := w.Anchor
	if floor != nil {
		w.Anchor = floor
	}
	w.Mark = nil
	if strings.TrimSpace(createSQL) == "" || w.Anchor == nil || w.Cut == nil {
		return none, "", nil
	}
	rows, err := loadRecordedDefinitions(ctx, db, schema, table, w)
	switch {
	case errors.Is(err, errSchemaChangesMissing):
		return none, "", nil
	case err != nil:
		return none, "", fmt.Errorf("read the recorded schema changes: %w", err)
	}
	newest, why := newestPlacedDefinition(rows, w, fullRead)
	if newest == nil || why != "" {
		return none, why, nil
	}
	at := newest.at()
	none.Fresh = start == nil || !(query.BinlogPos{File: newest.File, Pos: newest.Pos}).AtOrBefore(*start)
	if newest.Schema != schema || newest.Table != table {
		// The index's collation folds case and accents: Shop.orders is not
		// shop.orders, and SHOW CREATE TABLE names no schema to tell them by.
		return none, fmt.Sprintf("the newest schema change in the window (%s) was recorded for %s.%s", at, newest.Schema, newest.Table), nil
	}
	if !newest.Definition.Valid || newest.ReadAt.File == "" || newest.ReadAt.Pos == 0 {
		return none, fmt.Sprintf("capture recorded no definition with the newest schema change of the table (%s %s)", newest.Type, at), nil
	}
	stmt := query.BinlogPos{File: newest.File, Pos: newest.Pos}
	if !sameBinlogSequence(newest.ReadAt.File, stmt.File) || !stmt.AtOrBefore(newest.ReadAt) {
		return none, fmt.Sprintf("the definition recorded at %s was read at %s:%d, which is not after the statement", at, newest.ReadAt.File, newest.ReadAt.Pos), nil
	}
	for _, r := range rows {
		if r.beforeFullRead(fullRead) || !r.hasPos() || !sameBinlogSequence(r.File, stmt.File) {
			continue
		}
		p := query.BinlogPos{File: r.File, Pos: r.Pos}
		if p.AtOrBefore(stmt) || !p.AtOrBefore(newest.ReadAt) {
			continue
		}
		return recordedDef{Passing: true}, fmt.Sprintf("another schema change of the table (%s %s) is recorded after the one at %s and before its definition was read; an update that holds it uses the one read after it", r.Type, r.at(), at), nil
	}
	st, why := readCaptureState(ctx, db)
	if why != "" {
		return none, "", errors.New(why)
	}
	if !sameBinlogSequence(st.pos.File, newest.ReadAt.File) {
		return none, fmt.Sprintf("capture saves its position in another binlog sequence (%s) than the one the definition recorded at %s was read in (%s), so whether it is past that read cannot be told",
			st.pos.File, at, newest.ReadAt.File), nil
	}
	if !newest.ReadAt.AtOrBefore(st.pos) {
		return recordedDef{Passing: true}, fmt.Sprintf("capture has not saved a position past %s:%d, where the definition recorded at %s was read, so a schema change before it may not be on record yet; a later update uses it",
			newest.ReadAt.File, newest.ReadAt.Pos, at), nil
	}
	// The text of the one row, read last: a table altered often (partition
	// maintenance) holds thousands of them, and the list above reads none.
	var def string
	if err := db.QueryRowContext(ctx, `SELECT table_definition FROM schema_changes WHERE id = ?`, newest.ID).Scan(&def); err != nil {
		return none, "", fmt.Errorf("read the definition recorded at %s: %w", at, err)
	}
	if why := sameColumns(def, createSQL, table); why != "" {
		return none, why, nil
	}
	out, same, ok := spliceDefinition(createSQL, def, table)
	switch {
	case !ok:
		return none, "the definition recorded at " + at + " cannot be written the way a schema file holds one", nil
	case same:
		return recordedDef{Same: true}, "", nil
	}
	return recordedDef{Text: out, At: at, From: fmt.Sprintf("%s:%d", stmt.File, stmt.Pos)}, "", nil
}

// definitionClockSlack is how far before the table's last full read a
// statement may have run, by the source's clock against the reader's, and
// still be taken for one after it.
const definitionClockSlack = time.Hour

// definitionFloor is the position after which a definition capture recorded
// is not in the file's CREATE TABLE yet: its MetaKeyDefinitionFrom, which a
// file that stored one carries and every file written from it carries on,
// else the file's own anchor (a full read reads the definition with the rows,
// and a file from before the key moved its definition with its anchor).
//
// A floor is never past the file's anchor in one numbering. One that is, or
// that names another file sequence, is from a numbering that started over
// since, and the anchor is the floor.
func definitionFloor(m baseline.DumpMetadata) *query.BinlogPos {
	anchor := AnchorOf(m)
	p, ok := parseFilePos(m.DefinitionFrom)
	if !ok {
		return anchor
	}
	if anchor != nil && (!sameBinlogSequence(p.File, anchor.File) || !p.AtOrBefore(*anchor)) {
		return anchor
	}
	return &p
}

// definitionFromFor is the MetaKeyDefinitionFrom a written file carries: the
// statement whose definition it stores, else its source's floor.
func definitionFromFor(in mergeInput) string {
	if in.DefinitionFrom != "" {
		return in.DefinitionFrom
	}
	if p := definitionFloor(in.SourceBaseline.Metadata); p != nil {
		return fmt.Sprintf("%s:%d", p.File, p.Pos)
	}
	return ""
}

// parseFilePos reads "binlog.000007:1234".
func parseFilePos(v string) (query.BinlogPos, bool) {
	i := strings.LastIndexByte(v, ':')
	if i <= 0 {
		return query.BinlogPos{}, false
	}
	pos, err := strconv.ParseUint(v[i+1:], 10, 64)
	if err != nil || pos == 0 {
		return query.BinlogPos{}, false
	}
	return query.BinlogPos{File: v[:i], Pos: pos}, true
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
	return head + stmt, sameDefinition(old, stmt), true
}

// newestPlacedDefinition is the window's newest row by binlog position, the
// last one recorded when a statement was recorded more than once (a capture
// that read it again after a restart). nil when the window holds no row.
func newestPlacedDefinition(rows []recordedDefinitionRow, w DDLWindow, fullRead time.Time) (*recordedDefinitionRow, string) {
	var newest *recordedDefinitionRow
	for i := range rows {
		r := &rows[i]
		if r.beforeFullRead(fullRead) {
			if p := (query.BinlogPos{File: r.File, Pos: r.Pos}); r.hasPos() && sameBinlogSequence(r.File, w.Anchor.File) && !p.AtOrBefore(*w.Anchor) && p.AtOrBefore(*w.Cut) {
				// By its position it is in the window; by its time it is
				// not. A statement that ran for hours, or a source that is
				// a delayed replica, looks the same as an old numbering.
				slog.Debug("a recorded schema change is left out of the definition check: it ran well before the table's last full read",
					"table", r.Table, "type", r.Type, "at", r.at(), "full_read", fullRead.UTC().Format(time.RFC3339))
			}
			continue
		}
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
			table_definition IS NOT NULL, definition_read_file, definition_read_pos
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
			&r.Definition.Valid, &readFile, &readPos); err != nil {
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
		g, w := comparableColumn(got[i]), comparableColumn(want[i])
		if !reflect.DeepEqual(g, w) {
			return fmt.Sprintf("column %d of the recorded definition (%s) differs from the snapshot's (%s): it holds a later change of a column, and the next full read brings it", i+1, got[i].Name, want[i].Name)
		}
	}
	return ""
}

// comparableColumn is c as two definitions of one column compare: the
// spelling of a type's name is the writer's (an ALTER's VARCHAR, the server's
// varchar), and the Parquet node follows from the rest.
func comparableColumn(c baseline.Column) baseline.Column {
	c.ParquetType = nil
	c.MySQLType = strings.ToLower(c.MySQLType)
	c.DeclaredType = lowerOutsideQuotes(c.DeclaredType)
	// An integer's display width is the writer's too: MariaDB prints
	// bigint(20) where a line built from an ALTER's BIGINT has none, and
	// MySQL stopped printing it in 8.0.19. Not with ZEROFILL, where the
	// width is what the server pads to.
	if !strings.Contains(c.DeclaredType, "zerofill") {
		if folded := baseline.ComparableColumnType(c.DeclaredType); isIntegerType(folded) {
			c.DeclaredType = folded
		}
	}
	c.Collation = strings.ToLower(c.Collation)
	c.Charset = strings.ToLower(c.Charset)
	return c
}

// isIntegerType reports whether comparable, a type as
// baseline.ComparableColumnType spells it, is an integer type.
func isIntegerType(comparable string) bool {
	_, ok := integerRange[typeToken(comparable)]
	return ok
}

// lowerOutsideQuotes lowers a declared type's words, not its quoted values:
// ENUM('A') and enum('a') are two columns.
func lowerOutsideQuotes(s string) string {
	b := []byte(s)
	quoted := false
	for i, c := range b {
		switch {
		case c == '\'':
			quoted = !quoted
		case !quoted && c >= 'A' && c <= 'Z':
			b[i] = c + 'a' - 'A'
		}
	}
	return string(b)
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

// partitionClauseRe is the partitioning SHOW CREATE TABLE prints after the
// table options, to the end: "/*!50100 PARTITION BY ... */" on MySQL, bare on
// MariaDB.
var partitionClauseRe = regexp.MustCompile(`(?is)\n\s*(/\*!\d+\s+)?PARTITION\s+BY\s.*$`)

// sameDefinition reports whether two CREATE TABLE statements differ at most
// in what is not worth writing the table again for: the AUTO_INCREMENT
// counter, and the partitioning. A table whose partitions are added and
// dropped on a schedule would otherwise be rewritten in full after each one;
// its stored partition list stays the one of the last definition stored for
// it, or of its last full read.
func sameDefinition(a, b string) bool {
	norm := func(s string) string {
		s = partitionClauseRe.ReplaceAllString(s, "")
		return strings.TrimRight(withoutAutoIncrement(s), " \t\r\n;")
	}
	return norm(a) == norm(b)
}
