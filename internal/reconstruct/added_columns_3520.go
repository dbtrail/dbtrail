package reconstruct

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"math/big"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/ddltext"
	"github.com/dbtrail/dbtrail/internal/event"
	"github.com/dbtrail/dbtrail/internal/metadata"
	"github.com/dbtrail/dbtrail/internal/query"
	mysqldriver "github.com/go-sql-driver/mysql"
)

// Columns added inside the window (#3520).
//
// A MySQL ALTER TABLE ... ADD COLUMN changes the table's shape, so the shape
// check (checkBaselineSchemaCurrent) refused the table and the schedule read
// it again from the source in full. For a table whose only change since its
// backup is one or more added columns, that read is not needed: the rows that
// existed at the ADD hold the value MySQL gave them (NULL, or the column's
// constant default as the statement wrote it), and every row change after
// the ADD carries the column in its image.
//
// So the update fills the columns in instead, from what the index recorded:
//
//   - every statement on the table that may lie inside the window
//     (DDLWindow.place, the rule the destructive-DDL guard uses) is an ALTER
//     TABLE that only adds columns, and each one lies inside it by binlog
//     position: after the backup's anchor, at or before the run's cut. A
//     statement past the cut is one capture has not passed, and rows changed
//     before it could still reach the next update without the column;
//   - each column's definition is one whose value for existing rows is known
//     exactly (addedColumnFor), and agrees with the schema snapshot on type
//     and NULL-ness;
//   - the columns those statements add are exactly the ones the snapshot has
//     and the backup lacks, and the new CREATE TABLE puts them in the
//     snapshot's order.
//
// The new CREATE TABLE then goes through the same shape check, which must
// pass. Anything else keeps the refusal, with the reason added to it.
//
// A row in the merge that lacks an added column (the backup's own rows, and
// changes from before the ADD) gets its fill; a row that has it (a change
// after the ADD) keeps its own value. The table is written in full from the
// copy, never read from the source: with table deltas on it is rewritten,
// because a delta keeps the base file and its CREATE TABLE as they are.
//
// PostgreSQL never reaches this (its baselines carry no CREATE TABLE), and a
// MariaDB source keeps the refusal.

// addedColumn is one column a recorded ALTER TABLE adds inside the window.
type addedColumn struct {
	// Name as the schema snapshot spells it: the key row images use.
	Name string
	// Line is its line in the new CREATE TABLE, without indent or comma.
	Line string
	// Fill is what a row that existed at the ADD holds: nil for NULL, or the
	// value's text, which baseline.Writer converts by the column's type.
	Fill any
	// First and After are where the statement put it; neither is the end.
	First bool
	After string
}

// addedColumnsPlan is how a table's added columns are filled in.
type addedColumnsPlan struct {
	CreateTableSQL string
	Columns        []addedColumn
	byName         map[string]bool
}

func (p *addedColumnsPlan) index() {
	p.byName = make(map[string]bool, len(p.Columns))
	for _, c := range p.Columns {
		p.byName[c.Name] = true
	}
}

// has reports whether name is one of the planned columns, spelled as the
// snapshot spells it (row images use that spelling).
func (p *addedColumnsPlan) has(name string) bool {
	return p != nil && p.byName[name]
}

func (p *addedColumnsPlan) names() string {
	out := make([]string, len(p.Columns))
	for i, c := range p.Columns {
		out[i] = c.Name
	}
	return strings.Join(out, ", ")
}

// fill returns row with every planned column it lacks set to its fill. The
// row handed in is not changed: it may be a change map's image.
func (p *addedColumnsPlan) fill(row map[string]any) map[string]any {
	if p == nil {
		return row
	}
	var out map[string]any
	for _, c := range p.Columns {
		if _, ok := row[c.Name]; ok {
			continue
		}
		if out == nil {
			out = make(map[string]any, len(row)+len(p.Columns))
			for k, v := range row {
				out[k] = v
			}
		}
		out[c.Name] = c.Fill
	}
	if out == nil {
		return row
	}
	return out
}

// explainAddedColumns adds to a shape refusal why its added columns were not
// filled in. The refusal keeps its text and its ErrSchemaChanged tag.
func explainAddedColumns(err error, why string) error {
	if err == nil || why == "" {
		return err
	}
	return fmt.Errorf("%w. The added column(s) are not filled in from the recorded ALTER TABLE: %s", err, why)
}

// addedColumnsInput is what planAddedColumns needs from the fold.
type addedColumnsInput struct {
	DB            *sql.DB
	Schema, Table string
	// CreateSQL is the backup's CREATE TABLE; Names the schema snapshot the
	// shape check compares column names with.
	CreateSQL       string
	Names           *metadata.TableMeta
	SystemVersioned bool
	// Window is the fold's DDL window: the backup's time and anchor, the
	// run's target and cut, the backup's DDL mark.
	Window DDLWindow
}

// planAddedColumns returns how the columns added since the backup are filled
// in, or why they are not. ("" with a nil plan: nothing was added, and the
// refusal needs no word from here.)
func planAddedColumns(ctx context.Context, in addedColumnsInput) (*addedColumnsPlan, string) {
	if in.Names == nil || strings.TrimSpace(in.CreateSQL) == "" {
		return nil, ""
	}
	cols, err := baseline.ParseSchemaText(in.CreateSQL)
	if err != nil {
		return nil, ""
	}
	inBaseline := make(map[string]bool, len(cols))
	for _, c := range cols {
		inBaseline[strings.ToLower(c.Name)] = true
	}
	current := map[string]bool{}
	added := false
	for _, c := range in.Names.Columns {
		if c.IsGenerated {
			continue
		}
		current[strings.ToLower(c.Name)] = true
		if !inBaseline[strings.ToLower(c.Name)] {
			added = true
		}
	}
	if !added {
		return nil, ""
	}
	for name := range inBaseline {
		if !current[name] {
			return nil, "a column is also gone since the backup was taken"
		}
	}
	// The source's flavor and the capture's ledger, read strictly: an
	// unknown flavor is not taken for MySQL (query.SourceFlavor answers ""
	// for a missing row and for a failed read alike).
	st, why := readCaptureState(ctx, in.DB)
	if why != "" {
		return nil, why
	}
	switch st.flavor {
	case "mysql":
	case "postgres":
		return nil, ""
	case "mariadb":
		return nil, "the source is MariaDB, where this is not done"
	default:
		return nil, fmt.Sprintf("the source's flavor is %q, not MySQL", st.flavor)
	}
	if in.SystemVersioned {
		return nil, "the table is system-versioned"
	}
	rows, err := loadWindowDDLs(ctx, in.DB, in.Schema, in.Table, in.Window)
	switch {
	case errors.Is(err, errSchemaChangesMissing):
		return nil, "this index keeps no record of DDL statements (no schema_changes table)"
	case err != nil:
		return nil, "the recorded DDL statements could not be read: " + err.Error()
	}
	w, err := windowWithUsableMark(ctx, in.DB, rows, in.Window)
	if err != nil {
		return nil, "the snapshot's DDL mark could not be checked: " + err.Error()
	}
	adds, why := placeWindowAdds(rows, w, in.Schema, in.Table)
	if why != "" {
		return nil, why
	}
	if why := captureForFill(st, w, in.Schema, in.Table); why != "" {
		return nil, why
	}
	plan, why := buildAddedColumnsPlan(in.CreateSQL, in.Names, adds)
	if plan == nil {
		return nil, why
	}
	if why := checkAddSnapshots(ctx, in.DB, in.CreateSQL, plan, adds, in.Schema, in.Table); why != "" {
		return nil, why
	}
	return plan, ""
}

// windowDDL is one schema_changes row of the table, placed by the index
// server against the window (AfterSince, AtOrBeforeUntil) like the rows the
// destructive-DDL guard reads.
type windowDDL struct {
	destructiveDDL
	Schema, Table string
	Query         string
	// SnapshotID is the schema snapshot capture took when it read the
	// statement and decoded the rows after it with (schema_changes.snapshot_id);
	// not valid when that snapshot failed.
	SnapshotID sql.NullInt64
}

func (d windowDDL) at() string {
	return fmt.Sprintf("%s (%s:%d)", d.DetectedAt.UTC().Format(time.RFC3339), d.File, d.Pos)
}

// loadWindowDDLs reads every statement recorded for the table, and for any
// name that differs from it only by case, and the rows with no schema (before
// #1435): see loadRecordedDDLs, whose reading this is. A row too many can
// only refuse.
func loadWindowDDLs(ctx context.Context, db *sql.DB, schema, table string, w DDLWindow) ([]windowDDL, error) {
	rows, err := db.QueryContext(ctx, `SELECT id, detected_at, binlog_file, binlog_pos, schema_name, table_name,
			ddl_type, ddl_query, snapshot_id, detected_at > ?, detected_at <= ?
		FROM schema_changes
		WHERE (LOWER(schema_name) = LOWER(?) OR schema_name = '') AND LOWER(table_name) = LOWER(?)
		ORDER BY id`, w.Since, w.Until, schema, table)
	if err != nil {
		var me *mysqldriver.MySQLError
		if errors.As(err, &me) && me.Number == 1146 {
			return nil, errSchemaChangesMissing
		}
		return nil, err
	}
	defer rows.Close()
	var out []windowDDL
	for rows.Next() {
		var d windowDDL
		var file sql.NullString
		var pos sql.NullInt64
		if err := rows.Scan(&d.ID, &d.DetectedAt, &file, &pos, &d.Schema, &d.Table,
			&d.Type, &d.Query, &d.SnapshotID, &d.AfterSince, &d.AtOrBeforeUntil); err != nil {
			return nil, err
		}
		d.File = file.String
		if pos.Valid && pos.Int64 > 0 {
			d.Pos = uint64(pos.Int64)
		}
		out = append(out, d)
	}
	return out, rows.Err()
}

// windowWithUsableMark drops the window's DDL mark when it would leave a row
// out and no longer names its own row: findDestructiveDDL's rule.
func windowWithUsableMark(ctx context.Context, db *sql.DB, rows []windowDDL, w DDLWindow) (DDLWindow, error) {
	if w.Mark == nil {
		return w, nil
	}
	unmarked := w
	unmarked.Mark = nil
	for _, d := range rows {
		if w.place(d.destructiveDDL) != unmarked.place(d.destructiveDDL) {
			ok, err := markStillNamesItsRow(ctx, db, w.Mark)
			if err != nil {
				return w, err
			}
			if !ok {
				return unmarked, nil
			}
			return w, nil
		}
	}
	return w, nil
}

// windowAdd is one recorded ALTER TABLE inside the window and the columns it
// adds, in the statement's order.
type windowAdd struct {
	at   string
	pos  query.BinlogPos
	defs []ddltext.AddedColumnDef
	// snapshots are the schema snapshots recorded with the statement, one
	// per time capture read it (a replay after a restart reads it again and
	// takes another). An invalid one is a snapshot that failed.
	snapshots []sql.NullInt64
}

// placedAlter is one recorded ALTER TABLE proven inside the window by its
// binlog position.
type placedAlter struct {
	at            string
	pos           query.BinlogPos
	query, schema string
	// snapshots: see windowAdd.
	snapshots []sql.NullInt64
}

// placeWindowAlters returns the recorded ALTER TABLEs inside the window, in
// binlog order, or why the window cannot be read that way. Every row the
// window may hold (DDLWindow.place) must be an ALTER TABLE that reads says is
// of the one kind the caller applies (it returns the table the text names),
// proven inside by position; rows outside it are left alone. A row recorded
// twice (same position, same text: a capture that replayed it) counts once.
// does is the kind, for the refusal: "add columns".
func placeWindowAlters(rows []windowDDL, w DDLWindow, schema, table string,
	reads func(queryStr, defaultSchema string) (event.DDLTable, bool), does string) ([]placedAlter, string) {
	type key struct {
		file  string
		pos   uint64
		query string
	}
	seenRow := map[key]int{}
	var out []placedAlter
	for _, d := range rows {
		if w.place(d.destructiveDDL) == ddlOutside {
			continue
		}
		k := key{d.File, d.Pos, d.Query}
		if i, ok := seenRow[k]; ok {
			if i >= 0 {
				out[i].snapshots = append(out[i].snapshots, d.SnapshotID)
			}
			continue
		}
		seenRow[k] = -1
		if d.Schema != schema || d.Table != table {
			return nil, fmt.Sprintf("the %s recorded at %s names %q.%q, which cannot be told apart from this table",
				d.Type, d.at(), d.Schema, d.Table)
		}
		if d.Type != string(event.DDLAlterTable) {
			return nil, fmt.Sprintf("a %s is recorded in the window, at %s", d.Type, d.at())
		}
		if len(d.Query) >= maybeCutDDLBytes {
			return nil, fmt.Sprintf("the text of the ALTER TABLE recorded at %s may be cut short", d.at())
		}
		tbl, ok := reads(d.Query, d.Schema)
		if !ok {
			return nil, fmt.Sprintf("the ALTER TABLE recorded at %s does more than %s, or cannot be read", d.at(), does)
		}
		if tbl.Schema != schema || tbl.Table != table {
			return nil, fmt.Sprintf("the ALTER TABLE recorded at %s names %q.%q in its text", d.at(), tbl.Schema, tbl.Table)
		}
		pos := query.BinlogPos{File: d.File, Pos: d.Pos}
		switch {
		case !d.hasPos() || w.Anchor == nil || w.Cut == nil ||
			!sameBinlogSequence(d.File, w.Cut.File) || !sameBinlogSequence(w.Anchor.File, w.Cut.File):
			return nil, fmt.Sprintf("the ALTER TABLE recorded at %s cannot be placed by binlog position between the backup and this update", d.at())
		case pos.AtOrBefore(*w.Anchor):
			return nil, fmt.Sprintf("the ALTER TABLE recorded at %s is inside the window by its time but at or before the backup by its binlog position (%s:%d)",
				d.at(), w.Anchor.File, w.Anchor.Pos)
		case !pos.AtOrBefore(*w.Cut) || !d.AtOrBeforeUntil:
			return nil, fmt.Sprintf("capture has not passed the ALTER TABLE recorded at %s: this update stops at %s:%d",
				d.at(), w.Cut.File, w.Cut.Pos)
		}
		seenRow[k] = len(out)
		out = append(out, placedAlter{at: d.at(), pos: pos, query: d.Query, schema: d.Schema, snapshots: []sql.NullInt64{d.SnapshotID}})
	}
	sort.SliceStable(out, func(i, j int) bool {
		return out[i].pos.AtOrBefore(out[j].pos) && out[i].pos != out[j].pos
	})
	return out, ""
}

// placeWindowAdds returns the recorded ALTER TABLEs that add columns inside
// the window, in binlog order, or why the window cannot be read that way
// (placeWindowAlters).
func placeWindowAdds(rows []windowDDL, w DDLWindow, schema, table string) ([]windowAdd, string) {
	placed, why := placeWindowAlters(rows, w, schema, table, func(q, defaultSchema string) (event.DDLTable, bool) {
		tbl, _, ok := ddltext.AddedColumnDefs(q, defaultSchema)
		return tbl, ok
	}, "add columns")
	if why != "" {
		return nil, why
	}
	var adds []windowAdd
	for _, p := range placed {
		_, defs, _ := ddltext.AddedColumnDefs(p.query, p.schema)
		adds = append(adds, windowAdd{at: p.at, pos: p.pos, defs: defs, snapshots: p.snapshots})
	}
	seenCol := map[string]bool{}
	for _, a := range adds {
		for _, def := range a.defs {
			k := strings.ToLower(def.Name)
			if seenCol[k] {
				return nil, fmt.Sprintf("%s is added more than once in the window, so it was dropped in between", def.Name)
			}
			seenCol[k] = true
		}
	}
	return adds, ""
}

// buildAddedColumnsPlan turns the window's ADDs into a plan against the
// backup's CREATE TABLE and the schema snapshot (names).
func buildAddedColumnsPlan(createSQL string, names *metadata.TableMeta, adds []windowAdd) (*addedColumnsPlan, string) {
	cols, err := baseline.ParseSchemaText(createSQL)
	if err != nil {
		return nil, "the backup's CREATE TABLE cannot be read: " + err.Error()
	}
	inBaseline := make(map[string]bool, len(cols))
	for _, c := range cols {
		inBaseline[strings.ToLower(c.Name)] = true
	}
	snap := make(map[string]metadata.ColumnMeta, len(names.Columns))
	var missing []string
	for _, c := range names.Columns {
		snap[strings.ToLower(c.Name)] = c
	}
	for _, name := range names.PKColumns {
		if !inBaseline[strings.ToLower(name)] {
			return nil, name + " is part of the primary key now"
		}
	}
	plan := &addedColumnsPlan{}
	placed := map[string]bool{}
	for _, a := range adds {
		for _, def := range a.defs {
			k := strings.ToLower(def.Name)
			if inBaseline[k] {
				return nil, fmt.Sprintf("%s is in the backup and is added again in the window (ALTER TABLE at %s), so it was dropped in between", def.Name, a.at)
			}
			c, ok := snap[k]
			if !ok {
				return nil, fmt.Sprintf("%s is added in the window (ALTER TABLE at %s) and the schema snapshot does not have it", def.Name, a.at)
			}
			col, why := addedColumnFor(def, c)
			if why != "" {
				return nil, fmt.Sprintf("%s (ALTER TABLE at %s): %s", def.Name, a.at, why)
			}
			placed[k] = true
			plan.Columns = append(plan.Columns, col)
		}
	}
	for _, c := range names.Columns {
		if !c.IsGenerated && !inBaseline[strings.ToLower(c.Name)] && !placed[strings.ToLower(c.Name)] {
			missing = append(missing, c.Name)
		}
	}
	if len(missing) > 0 {
		return nil, "no ALTER TABLE recorded inside the window adds " + strings.Join(missing, ", ")
	}
	out, why := withAddedColumnLines(createSQL, plan.Columns)
	if why != "" {
		return nil, why
	}
	newCols, err := baseline.ParseSchemaText(out)
	if err != nil {
		return nil, "the CREATE TABLE with the added columns cannot be read: " + err.Error()
	}
	var got, want []string
	for _, c := range newCols {
		got = append(got, strings.ToLower(c.Name))
	}
	for _, c := range names.Columns {
		if !c.IsGenerated {
			want = append(want, strings.ToLower(c.Name))
		}
	}
	if strings.Join(got, ",") != strings.Join(want, ",") {
		return nil, fmt.Sprintf("the columns would be in the order %s, and the schema snapshot has %s",
			strings.Join(got, ", "), strings.Join(want, ", "))
	}
	plan.CreateTableSQL = out
	plan.index()
	return plan, ""
}

// columnLineRe is a column's line in a CREATE TABLE as SHOW CREATE TABLE
// prints it (baseline's colRe reads the same lines).
var columnLineRe = regexp.MustCompile("^\\s+`([^`]+)`\\s")

// withAddedColumnLines returns createSQL with a line for each column, put
// where its statement put it, in order. It reads the layout SHOW CREATE TABLE
// prints, one column per line, and refuses any other.
func withAddedColumnLines(createSQL string, cols []addedColumn) (string, string) {
	lines := strings.Split(createSQL, "\n")
	head := -1
	for i, l := range lines {
		t := strings.ToUpper(strings.TrimSpace(l))
		if strings.HasPrefix(t, "CREATE") && strings.Contains(t, "TABLE") && strings.HasSuffix(t, "(") {
			head = i
			break
		}
	}
	if head < 0 {
		return "", "the backup's CREATE TABLE is not laid out one column per line"
	}
	for _, c := range cols {
		// The column lines, after the header, up to the first other line.
		end := head + 1
		for end < len(lines) && columnLineRe.MatchString(lines[end]) {
			end++
		}
		if end == head+1 || end >= len(lines) || !bodyEndLine(lines[end]) {
			return "", "the backup's CREATE TABLE is not laid out one column per line"
		}
		at := end - 1 // at the end
		switch {
		case c.First:
			at = head
		case c.After != "":
			at = -1
			for i := head + 1; i < end; i++ {
				if m := columnLineRe.FindStringSubmatch(lines[i]); m != nil && strings.EqualFold(m[1], c.After) {
					at = i
					break
				}
			}
			if at < 0 {
				return "", fmt.Sprintf("%s is added AFTER %s, which the CREATE TABLE does not have", c.Name, c.After)
			}
		}
		line := "  " + c.Line
		switch {
		case at == head:
			line += ","
		case strings.HasSuffix(strings.TrimRight(lines[at], " "), ","):
			line += ","
		default:
			lines[at] = strings.TrimRight(lines[at], " ") + ","
		}
		lines = append(lines[:at+1], append([]string{line}, lines[at+1:]...)...)
	}
	return strings.Join(lines, "\n"), ""
}

// bodyEndLine is the first line of a CREATE TABLE body that is not a column:
// a key, a constraint, or the closing parenthesis.
func bodyEndLine(l string) bool {
	t := strings.ToUpper(strings.TrimSpace(l))
	for _, p := range []string{"PRIMARY", "UNIQUE", "KEY", "INDEX", "CONSTRAINT", "FULLTEXT", "SPATIAL", "CHECK", ")"} {
		if strings.HasPrefix(t, p) {
			return true
		}
	}
	return false
}

// defToken is one token of a column definition.
type defToken struct {
	kind byte   // 'w' word, 'n' number, 's' single-quoted string, 'b' backticked name, 'g' parenthesised group
	text string // a string's or a name's content (doubled quotes undone), a group's inside, else the token
	raw  string
}

func definitionTokens(s string) ([]defToken, bool) {
	var out []defToken
	isDigit := func(c byte) bool { return c >= '0' && c <= '9' }
	for i := 0; i < len(s); {
		c := s[i]
		switch {
		case c == ' ':
			i++
		case c == '\'' || c == '`':
			j := i + 1
			for ; j < len(s); j++ {
				if s[j] == c {
					if j+1 < len(s) && s[j+1] == c {
						j++
						continue
					}
					break
				}
			}
			if j >= len(s) {
				return nil, false
			}
			kind := byte('s')
			if c == '`' {
				kind = 'b'
			}
			q := string(c)
			out = append(out, defToken{kind: kind, text: strings.ReplaceAll(s[i+1:j], q+q, q), raw: s[i : j+1]})
			i = j + 1
		case c == '(':
			end := closingParenOf(s, i)
			if end < 0 {
				return nil, false
			}
			out = append(out, defToken{kind: 'g', text: s[i+1 : end], raw: s[i : end+1]})
			i = end + 1
		case isDigit(c) || (c == '-' || c == '+') && i+1 < len(s) && isDigit(s[i+1]):
			j := i + 1
			for j < len(s) && (ddltext.IsNameRune(rune(s[j])) || s[j] == '.') {
				j++
			}
			out = append(out, defToken{kind: 'n', text: s[i:j], raw: s[i:j]})
			i = j
		case ddltext.IsNameRune(rune(c)):
			j := i
			for j < len(s) && ddltext.IsNameRune(rune(s[j])) {
				j++
			}
			out = append(out, defToken{kind: 'w', text: s[i:j], raw: s[i:j]})
			i = j
		default:
			return nil, false
		}
	}
	return out, true
}

// closingParenOf returns the index of the parenthesis closing the one at
// s[i], skipping quoted text, or -1.
func closingParenOf(s string, i int) int {
	depth := 0
	for j := i; j < len(s); j++ {
		switch s[j] {
		case '\'', '`', '"':
			q := s[j]
			for j++; j < len(s); j++ {
				if s[j] == q {
					if j+1 < len(s) && s[j+1] == q {
						j++
						continue
					}
					break
				}
			}
			if j >= len(s) {
				return -1
			}
		case '(':
			depth++
		case ')':
			if depth--; depth == 0 {
				return j
			}
		}
	}
	return -1
}

// columnDefinition is what a recorded ADD says about one column.
type columnDefinition struct {
	token    string // the type word, lower case
	declared string // the type as declared, for the comparison with COLUMN_TYPE
	notNull  bool
	hasDef   bool
	def      defToken // the DEFAULT's token when hasDef
	comment  string   // the COMMENT's quoted text as written
	autoInc  bool     // AUTO_INCREMENT: an added column's is refused, a modified one's is kept (#3749)
	first    bool
	after    string
}

func parseColumnDefinition(s string) (columnDefinition, string) {
	var d columnDefinition
	toks, ok := definitionTokens(s)
	if !ok || len(toks) == 0 || toks[0].kind != 'w' {
		return d, "its definition cannot be read"
	}
	d.token = strings.ToLower(toks[0].text)
	d.declared = d.token
	i := 1
	if i < len(toks) && toks[i].kind == 'g' {
		d.declared += "(" + toks[i].text + ")"
		i++
	}
typeWords:
	for ; i < len(toks) && toks[i].kind == 'w'; i++ {
		switch strings.ToUpper(toks[i].text) {
		case "UNSIGNED":
			d.declared += " unsigned"
		case "SIGNED":
		case "ZEROFILL":
			return d, "its definition says ZEROFILL"
		default:
			break typeWords
		}
	}
	if d.token == "timestamp" {
		return d, "it is a TIMESTAMP, whose default for existing rows depends on server settings"
	}
	if d.token == "serial" {
		return d, "its definition says SERIAL"
	}
	sawNull := false
	for i < len(toks) {
		t := toks[i]
		if t.kind != 'w' {
			return d, "its definition cannot be read"
		}
		next := func() (defToken, bool) {
			if i+1 < len(toks) {
				return toks[i+1], true
			}
			return defToken{}, false
		}
		switch w := strings.ToUpper(t.text); w {
		case "NOT":
			n, ok := next()
			if !ok || n.kind != 'w' || !strings.EqualFold(n.text, "NULL") || d.notNull || sawNull {
				return d, "its definition says NOT NULL in a way that cannot be read"
			}
			d.notNull = true
			i += 2
		case "NULL":
			if d.notNull || sawNull {
				return d, "its definition says NULL in a way that cannot be read"
			}
			sawNull = true
			i++
		case "DEFAULT":
			n, ok := next()
			if !ok || d.hasDef {
				return d, "its DEFAULT cannot be read"
			}
			switch {
			case n.kind == 'w' && strings.EqualFold(n.text, "NULL"), n.kind == 'n', n.kind == 's':
			default:
				return d, fmt.Sprintf("its DEFAULT is %s, an expression or a function, so the value each row got is not known", n.raw)
			}
			d.hasDef, d.def = true, n
			i += 2
		case "COMMENT":
			n, ok := next()
			if !ok || n.kind != 's' {
				return d, "its COMMENT cannot be read"
			}
			d.comment = n.raw
			i += 2
		case "VISIBLE":
			i++
		case "AUTO_INCREMENT":
			if d.autoInc {
				return d, "its definition says AUTO_INCREMENT twice"
			}
			d.autoInc = true
			i++
		case "FIRST":
			if i != len(toks)-1 {
				return d, "FIRST is not the end of its definition"
			}
			d.first = true
			i++
		case "AFTER":
			n, ok := next()
			if !ok || (n.kind != 'w' && n.kind != 'b') || i+1 != len(toks)-1 {
				return d, "AFTER is not followed by a name at the end of its definition"
			}
			d.after = n.text
			i += 2
		default:
			return d, "its definition says " + w
		}
	}
	return d, ""
}

// integerRange is each integer type's range, signed and unsigned.
var integerRange = map[string][2]*big.Int{
	"tinyint":   {big.NewInt(math.MinInt8), big.NewInt(math.MaxInt8)},
	"smallint":  {big.NewInt(math.MinInt16), big.NewInt(math.MaxInt16)},
	"mediumint": {big.NewInt(-8388608), big.NewInt(8388607)},
	"int":       {big.NewInt(math.MinInt32), big.NewInt(math.MaxInt32)},
	"bigint":    {big.NewInt(math.MinInt64), big.NewInt(math.MaxInt64)},
}

var integerUnsignedMax = map[string]*big.Int{
	"tinyint":   big.NewInt(math.MaxUint8),
	"smallint":  big.NewInt(math.MaxUint16),
	"mediumint": big.NewInt(16777215),
	"int":       big.NewInt(math.MaxUint32),
	"bigint":    new(big.Int).SetUint64(math.MaxUint64),
}

var integerLiteralRe = regexp.MustCompile(`^[+-]?[0-9]+$`)

// asciiCompatibleCharsets are the character sets in which a printable ASCII
// default is the same bytes, and so the same text the copy holds.
var asciiCompatibleCharsets = map[string]bool{
	"utf8mb4": true, "utf8mb3": true, "utf8": true, "latin1": true, "ascii": true,
}

// addedColumnFor decides one added column: its line in the new CREATE TABLE
// and what the rows that existed at the ADD hold, from the statement's
// definition and the schema snapshot's column c. The value must be the one
// MySQL gave those rows, exactly as a row image after the ADD would carry
// it; what is not known that exactly is refused.
func addedColumnFor(def ddltext.AddedColumnDef, c metadata.ColumnMeta) (addedColumn, string) {
	out := addedColumn{Name: c.Name}
	if strings.ContainsRune(c.Name, '`') {
		return out, "its name holds a backtick"
	}
	if c.IsGenerated {
		return out, "the schema snapshot has it as a generated column"
	}
	if c.IsPK {
		return out, "it is part of the primary key now"
	}
	d, why := parseColumnDefinition(def.Definition)
	if why != "" {
		return out, why
	}
	if d.autoInc {
		return out, "its definition says AUTO_INCREMENT"
	}
	out.First, out.After = d.first, d.after
	if strings.TrimSpace(c.ColumnType) == "" {
		return out, "the schema snapshot does not record its column type"
	}
	if baseline.ComparableColumnType(d.declared) != baseline.ComparableColumnType(c.ColumnType) {
		return out, fmt.Sprintf("the statement declares %s and the schema snapshot has %s", d.declared, c.ColumnType)
	}
	switch {
	case c.IsNullable == "YES" && d.notNull, c.IsNullable == "NO" && !d.notNull:
		return out, fmt.Sprintf("the statement and the schema snapshot disagree on NULL (snapshot IS_NULLABLE=%s)", c.IsNullable)
	case c.IsNullable != "YES" && c.IsNullable != "NO":
		return out, "the schema snapshot does not record whether it allows NULL"
	}
	dataType := strings.ToLower(strings.TrimSpace(c.DataType))
	_, isInt := integerRange[dataType]
	isText := dataType == "varchar" || dataType == "char"
	unsigned := strings.Contains(strings.ToLower(c.ColumnType), "unsigned")
	var fill any
	literal := false
	switch {
	case d.hasDef && d.def.kind == 'w': // DEFAULT NULL
		if d.notNull {
			return out, "it is NOT NULL with DEFAULT NULL"
		}
	case d.hasDef && isInt:
		text := d.def.text
		if !integerLiteralRe.MatchString(text) {
			return out, fmt.Sprintf("its DEFAULT %s is not a whole number", d.def.raw)
		}
		n, _ := new(big.Int).SetString(strings.TrimPrefix(text, "+"), 10)
		lo, hi := integerRange[dataType][0], integerRange[dataType][1]
		if unsigned {
			lo, hi = big.NewInt(0), integerUnsignedMax[dataType]
		}
		if n.Cmp(lo) < 0 || n.Cmp(hi) > 0 {
			return out, fmt.Sprintf("its DEFAULT %s is out of range for %s", d.def.raw, c.ColumnType)
		}
		fill, literal = n.String(), true
	case d.hasDef && isText:
		if d.def.kind != 's' {
			return out, fmt.Sprintf("its DEFAULT %s is not a quoted string", d.def.raw)
		}
		// ddltext does not read a statement with an empty quote (#1675), so
		// this is never reached from a recorded one; refused here too, so the
		// rule is one rule wherever it is read from.
		if d.def.text == "" {
			return out, "its DEFAULT is an empty string, which is not filled in here"
		}
		if why := textFillWhy(d.def.text, c, dataType); why != "" {
			return out, why
		}
		fill, literal = d.def.text, true
	case d.hasDef:
		return out, fmt.Sprintf("a DEFAULT on a %s column is not filled in here", dataType)
	case d.notNull && isInt:
		fill = "0"
	case d.notNull && isText:
		if why := textFillWhy("", c, dataType); why != "" {
			return out, why
		}
		fill = ""
	case d.notNull:
		return out, fmt.Sprintf("it is NOT NULL with no DEFAULT, and the value MySQL gives existing rows of a %s column is not filled in here", dataType)
	}
	out.Fill = fill
	out.Line = "`" + c.Name + "` " + strings.TrimSpace(c.ColumnType)
	if d.notNull {
		out.Line += " NOT NULL"
	}
	if literal {
		out.Line += " DEFAULT '" + strings.ReplaceAll(fill.(string), "'", "''") + "'"
	}
	if d.comment != "" {
		out.Line += " COMMENT " + d.comment
	}
	return out, ""
}

// textFillWhy says why a CHAR or VARCHAR value cannot be filled in, or "".
func textFillWhy(v string, c metadata.ColumnMeta, dataType string) string {
	cs := strings.ToLower(strings.TrimSpace(c.CharacterSet))
	if !asciiCompatibleCharsets[cs] {
		return fmt.Sprintf("its character set %q is not one whose text is filled in here", c.CharacterSet)
	}
	for i := 0; i < len(v); i++ {
		if v[i] < 0x20 || v[i] > 0x7e {
			return "its DEFAULT is not plain ASCII text"
		}
	}
	if dataType == "char" && strings.HasSuffix(v, " ") {
		return "its DEFAULT ends in a space, which a CHAR column does not return"
	}
	if n, ok := textLength(c.ColumnType); !ok || len(v) > n {
		return fmt.Sprintf("its DEFAULT is longer than %s", c.ColumnType)
	}
	return ""
}

var textLengthRe = regexp.MustCompile(`^(?i)(?:var)?char\((\d+)\)`)

func textLength(columnType string) (int, bool) {
	m := textLengthRe.FindStringSubmatch(strings.TrimSpace(columnType))
	if m == nil {
		return 0, false
	}
	n, err := strconv.Atoi(m[1])
	return n, err == nil
}
