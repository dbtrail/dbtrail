package reconstruct

import (
	"context"
	"database/sql"
	"fmt"
	"math/big"
	"strings"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/ddltext"
	"github.com/dbtrail/dbtrail/internal/event"
	"github.com/dbtrail/dbtrail/internal/metadata"
)

// A column whose type changed since the backup (#3749) used to refuse the
// table in a snapshot update, and a refused table is read again from the
// source. When the change only widened the type, the update can write the
// table again from the previous copy on its own: a wider type holds every
// value the narrower one did, unchanged, so the values the copy and the
// index already hold are the column's values. It borrows the proofs of the
// dropped-columns update:
//
//   - every statement the window holds for the table is an ALTER TABLE that
//     only has MODIFY clauses (ddltext.ModifiedColumns), placed by binlog
//     position after the backup and at or before the update's cut
//     (placeWindowAlters);
//   - capture has saved its position past the cut and dropped no row change
//     of the table since the backup (captureForFill);
//   - each statement's schema snapshot shows the table as that statement
//     left it (snapshotsShowStatement);
//   - the columns, with the new definitions, are the schema snapshot's.
//
// What counts as widening (widenedType): an integer type to an integer type
// whose range holds the old one's (INT to BIGINT, INT UNSIGNED to BIGINT),
// and a VARCHAR to a VARCHAR at least as long in the same character set. A
// column may also stop being NOT NULL. Everything else is refused, and the
// table is read again as before: a narrower type, another family of types,
// NULL to NOT NULL (the server may have changed rows with no row change
// recorded), a character set that moves.
//
// The rows need no step of their own: the writer renders each value by the
// type of the CREATE TABLE it writes under, and the file is written again
// whole, because the column's stored type changed.
//
// MODIFY replaces the column's whole definition, so the column's new line is
// built from the statement alone, not from the backup's line: the type, NOT
// NULL, a literal DEFAULT, AUTO_INCREMENT, a COMMENT. A definition with any
// other word is refused. No other line of the CREATE TABLE changes: a key,
// a constraint or the partitioning names the column, not its type.
//
// Not done: CHANGE COLUMN (it can rename as well), a MODIFY that moves the
// column (FIRST, AFTER), a window that also adds, drops or renames a
// column, MariaDB, a system-versioned table.

// widenedColumn is one column given a new definition inside the window.
type widenedColumn struct {
	Name string // as the backup spells it
	// From and To are the declared types, as baseline.ComparableColumnType
	// spells them: the backup's and the one after the window's last MODIFY.
	From, To string
}

// widenedColumnsPlan is how a table whose columns were widened inside a
// window is written.
type widenedColumnsPlan struct {
	// CreateTableSQL is the backup's statement with the new column lines.
	CreateTableSQL string
	Columns        []widenedColumn
}

// names is the plan's columns for a message: "a (int to bigint), b (...)".
func (p *widenedColumnsPlan) names() string {
	out := make([]string, len(p.Columns))
	for i, c := range p.Columns {
		out[i] = fmt.Sprintf("%s (%s to %s)", c.Name, c.From, c.To)
	}
	return strings.Join(out, ", ")
}

// explainWidenedColumns adds to a shape refusal why its retyped columns were
// not written from the copy. The refusal keeps its text and its
// ErrSchemaChanged tag.
func explainWidenedColumns(err error, why string) error {
	if err == nil || why == "" {
		return err
	}
	return fmt.Errorf("%w. The column(s) whose type changed are not written from the copy by the recorded ALTER TABLE: %s", err, why)
}

// planWidenedColumns returns how the columns widened since the backup are
// written, or why they are not. "" with a nil plan says this is not a
// MODIFY: a column is gone or new, or no ALTER TABLE the window may hold
// only modifies columns, and the refusal is another plan's to word.
func planWidenedColumns(ctx context.Context, in addedColumnsInput) (*widenedColumnsPlan, string) {
	if in.Names == nil || strings.TrimSpace(in.CreateSQL) == "" {
		return nil, ""
	}
	cols, err := baseline.ParseSchemaText(in.CreateSQL)
	if err != nil {
		return nil, ""
	}
	current := map[string]bool{}
	for _, c := range in.Names.Columns {
		if !c.IsGenerated {
			current[strings.ToLower(c.Name)] = true
		}
	}
	if len(current) != len(cols) {
		return nil, ""
	}
	for _, c := range cols {
		if !current[strings.ToLower(c.Name)] {
			return nil, ""
		}
	}
	rows, err := loadWindowDDLs(ctx, in.DB, in.Schema, in.Table, in.Window)
	if err != nil {
		return nil, ""
	}
	w, err := windowWithUsableMark(ctx, in.DB, rows, in.Window)
	if err != nil {
		return nil, ""
	}
	modifies := false
	for _, d := range rows {
		if w.place(d.destructiveDDL) == ddlOutside {
			continue
		}
		if _, _, ok := ddltext.ModifiedColumns(d.Query, d.Schema); ok {
			modifies = true
		}
	}
	if !modifies {
		return nil, ""
	}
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
	steps, why := placeWindowModifies(rows, w, in.Schema, in.Table)
	if why != "" {
		return nil, why
	}
	if why := captureForFill(st, w, in.Schema, in.Table); why != "" {
		return nil, why
	}
	return buildWidenedColumnsPlan(ctx, in.DB, in.CreateSQL, steps, in.Schema, in.Table)
}

// windowModify is one recorded ALTER TABLE inside the window and the columns
// it gives a new definition, in the statement's order.
type windowModify struct {
	at        string
	defs      []ddltext.AddedColumnDef
	snapshots []sql.NullInt64
}

// placeWindowModifies returns the recorded ALTER TABLEs that modify columns
// inside the window, in binlog order, or why the window cannot be read that
// way (placeWindowAlters).
func placeWindowModifies(rows []windowDDL, w DDLWindow, schema, table string) ([]windowModify, string) {
	placed, why := placeWindowAlters(rows, w, schema, table, func(q, defaultSchema string) (event.DDLTable, bool) {
		tbl, _, ok := ddltext.ModifiedColumns(q, defaultSchema)
		return tbl, ok
	}, "modify columns")
	if why != "" {
		return nil, why
	}
	var out []windowModify
	for _, p := range placed {
		_, defs, _ := ddltext.ModifiedColumns(p.query, p.schema)
		out = append(out, windowModify{at: p.at, defs: defs, snapshots: p.snapshots})
	}
	return out, ""
}

// buildWidenedColumnsPlan applies the window's MODIFYs, in order, to the
// backup's CREATE TABLE, checking after each statement that the schema
// snapshot capture took at it shows the table that way.
func buildWidenedColumnsPlan(ctx context.Context, db *sql.DB, createSQL string, steps []windowModify, schema, table string) (*widenedColumnsPlan, string) {
	first, err := baseline.ParseSchemaText(createSQL)
	if err != nil {
		return nil, "the backup's CREATE TABLE cannot be read: " + err.Error()
	}
	firstCharsets := baseline.ColumnCharsets(createSQL, first)
	plan := &widenedColumnsPlan{}
	at := map[string]int{} // lower-case name -> index in plan.Columns
	resolvers := map[int64]*metadata.Resolver{}
	cur := createSQL
	for _, s := range steps {
		cols, err := baseline.ParseSchemaText(cur)
		if err != nil {
			return nil, "the CREATE TABLE before the ALTER TABLE at " + s.at + " cannot be read: " + err.Error()
		}
		byName := make(map[string]baseline.Column, len(cols))
		for _, c := range cols {
			byName[strings.ToLower(c.Name)] = c
		}
		lines := map[string]string{}
		for _, def := range s.defs {
			k := strings.ToLower(def.Name)
			c, ok := byName[k]
			if !ok {
				return nil, fmt.Sprintf("%s is modified in the window (ALTER TABLE at %s) and the backup has no such column to write", def.Name, s.at)
			}
			line, to, why := widenedColumnLine(c, def)
			if why != "" {
				return nil, fmt.Sprintf("%s (ALTER TABLE at %s): %s", c.Name, s.at, why)
			}
			lines[k] = line
			if i, ok := at[k]; ok {
				plan.Columns[i].To = to
			} else {
				at[k] = len(plan.Columns)
				plan.Columns = append(plan.Columns, widenedColumn{Name: c.Name, From: baseline.ComparableColumnType(c.DeclaredType), To: to})
			}
		}
		next, why := withColumnLines(cur, lines)
		if why != "" {
			return nil, why
		}
		if why := snapshotsShowStatement(ctx, db, resolvers, s.at, s.snapshots, next, schema, table); why != "" {
			return nil, why
		}
		cur = next
	}
	last, err := baseline.ParseSchemaText(cur)
	if err != nil {
		return nil, "the CREATE TABLE with the new definitions cannot be read: " + err.Error()
	}
	// MODIFY with no CHARACTER SET gives the column the table's, whatever
	// it had: the values are then stored again in another character set.
	lastCharsets := baseline.ColumnCharsets(cur, last)
	for _, c := range plan.Columns {
		if !strings.HasPrefix(c.To, "varchar") {
			continue
		}
		was, now := firstCharsets[c.Name], lastCharsets[c.Name]
		if was == "" || now == "" {
			return nil, fmt.Sprintf("the character set of %s is not known from the backup's CREATE TABLE", c.Name)
		}
		if was != now {
			return nil, fmt.Sprintf("%s was in character set %s, and a MODIFY that names none moves it to the table's, %s", c.Name, was, now)
		}
	}
	plan.CreateTableSQL = cur
	return plan, ""
}

// widenedColumnLine returns the line a MODIFY leaves for column c in the
// CREATE TABLE, as SHOW CREATE TABLE lays one out, and the new type as
// baseline.ComparableColumnType spells it; or why the statement is not one
// this update applies. The line is built from the statement alone: MODIFY
// keeps nothing of the old definition.
func widenedColumnLine(c baseline.Column, def ddltext.AddedColumnDef) (line, to, why string) {
	if strings.ContainsRune(c.Name, '`') {
		return "", "", "its name holds a backtick"
	}
	d, why := parseColumnDefinition(def.Definition)
	if why != "" {
		return "", "", why
	}
	if d.first || d.after != "" {
		return "", "", "the statement also moves the column (FIRST or AFTER)"
	}
	from := baseline.ComparableColumnType(c.DeclaredType)
	to = baseline.ComparableColumnType(d.declared)
	if why := widenedType(c.DeclaredType, from, to); why != "" {
		return "", "", why
	}
	if !c.NotNull && d.notNull {
		return "", "", "it goes from NULL to NOT NULL, and what the server did to the rows that held NULL is not recorded"
	}
	_, isInt := integerRange[typeToken(to)]
	line = "`" + c.Name + "` " + to
	if d.notNull {
		line += " NOT NULL"
	}
	switch {
	case d.autoInc:
		if d.hasDef || !isInt {
			return "", "", "its definition says AUTO_INCREMENT in a way that cannot be read"
		}
		line += " AUTO_INCREMENT"
	case d.hasDef && d.def.kind == 'w': // DEFAULT NULL
		if d.notNull {
			return "", "", "it is NOT NULL with DEFAULT NULL"
		}
		line += " DEFAULT NULL"
	case d.hasDef && isInt:
		text := d.def.text
		if !integerLiteralRe.MatchString(text) {
			return "", "", fmt.Sprintf("its DEFAULT %s is not a whole number", d.def.raw)
		}
		n, _ := new(big.Int).SetString(strings.TrimPrefix(text, "+"), 10)
		lo, hi := integerBounds(to)
		if n.Cmp(lo) < 0 || n.Cmp(hi) > 0 {
			return "", "", fmt.Sprintf("its DEFAULT %s is out of range for %s", d.def.raw, to)
		}
		line += " DEFAULT '" + n.String() + "'"
	case d.hasDef:
		if d.def.kind != 's' {
			return "", "", fmt.Sprintf("its DEFAULT %s is not a quoted string", d.def.raw)
		}
		for i := 0; i < len(d.def.text); i++ {
			if d.def.text[i] < 0x20 || d.def.text[i] > 0x7e {
				return "", "", "its DEFAULT is not plain ASCII text"
			}
		}
		if n, ok := textLength(to); !ok || len(d.def.text) > n {
			return "", "", fmt.Sprintf("its DEFAULT is longer than %s", to)
		}
		line += " DEFAULT '" + strings.ReplaceAll(d.def.text, "'", "''") + "'"
	case !d.notNull:
		line += " DEFAULT NULL"
	}
	if d.comment != "" {
		line += " COMMENT " + d.comment
	}
	return line, to, ""
}

// integerBounds is the range of an integer type spelled as
// baseline.ComparableColumnType spells it ("int", "bigint unsigned").
func integerBounds(comparable string) (lo, hi *big.Int) {
	token := typeToken(comparable)
	if strings.HasSuffix(comparable, " unsigned") {
		return big.NewInt(0), integerUnsignedMax[token]
	}
	return integerRange[token][0], integerRange[token][1]
}

// widenedType says why a column declared as declared (from, in
// baseline.ComparableColumnType's spelling) cannot be written under the type
// to from the values the copy has, "" when it can: every value of from is a
// value of to, stored and read the same way.
func widenedType(declared, from, to string) string {
	if strings.Contains(strings.ToLower(declared), "zerofill") {
		return "it is a ZEROFILL column"
	}
	fromToken, toToken := typeToken(from), typeToken(to)
	_, fromInt := integerRange[fromToken]
	_, toInt := integerRange[toToken]
	switch {
	case fromInt && toInt:
		lo, hi := integerBounds(from)
		newLo, newHi := integerBounds(to)
		if newLo.Cmp(lo) > 0 || newHi.Cmp(hi) < 0 {
			return fmt.Sprintf("%s does not hold every value of %s", to, from)
		}
		return ""
	case fromToken == "varchar" && toToken == "varchar":
		n, ok := textLength(from)
		m, ok2 := textLength(to)
		if !ok || !ok2 {
			return fmt.Sprintf("the lengths of %s and %s cannot be read", from, to)
		}
		if m < n {
			return fmt.Sprintf("%s is shorter than %s", to, from)
		}
		return ""
	}
	return fmt.Sprintf("a change from %s to %s is not one the copy's values are written under: only an integer type to a wider one and a VARCHAR to a longer one are", from, to)
}

// withColumnLines returns createSQL with the line of each column in lines
// (by lower-case name) replaced, keeping the line's indent and its comma.
// It reads the layout SHOW CREATE TABLE prints, one column per line, and
// refuses any other.
func withColumnLines(createSQL string, lines map[string]string) (string, string) {
	const layout = "the backup's CREATE TABLE is not laid out one column per line"
	all := strings.Split(createSQL, "\n")
	head := -1
	for i, l := range all {
		t := strings.ToUpper(strings.TrimSpace(l))
		if strings.HasPrefix(t, "CREATE") && strings.Contains(t, "TABLE") && strings.HasSuffix(t, "(") {
			head = i
			break
		}
	}
	if head < 0 {
		return "", layout
	}
	end := head + 1
	for end < len(all) && columnLineRe.MatchString(all[end]) {
		end++
	}
	if end == head+1 || end >= len(all) || !bodyEndLine(all[end]) {
		return "", layout
	}
	out := append([]string{}, all...)
	found := 0
	for i := head + 1; i < end; i++ {
		m := columnLineRe.FindStringSubmatchIndex(all[i])
		if m == nil {
			continue
		}
		line, ok := lines[strings.ToLower(all[i][m[2]:m[3]])]
		if !ok {
			continue
		}
		found++
		comma := ""
		if strings.HasSuffix(strings.TrimRight(all[i], " \t\r"), ",") {
			comma = ","
		}
		out[i] = all[i][:m[2]-1] + line + comma
	}
	if found != len(lines) {
		return "", "a modified column has no line in the backup's CREATE TABLE"
	}
	return strings.Join(out, "\n"), ""
}
