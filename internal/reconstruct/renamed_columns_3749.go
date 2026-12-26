package reconstruct

import (
	"context"
	"database/sql"
	"fmt"
	"strings"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/ddltext"
	"github.com/dbtrail/dbtrail/internal/event"
	"github.com/dbtrail/dbtrail/internal/metadata"
)

// A column renamed since the backup (#3749) used to refuse the table in a
// snapshot update, and a refused table is read again from the source. The
// update can rename it in the copy on its own: the values are the ones the
// copy and the index already hold, under another name. It is the
// dropped-columns update with one more step, and it borrows the same proofs:
//
//   - every statement the window holds for the table is an ALTER TABLE that
//     only renames columns (ddltext.RenamedColumns), placed by binlog
//     position after the backup and at or before the update's cut
//     (placeWindowAlters);
//   - capture has saved its position past the cut and dropped no row change
//     of the table since the backup (captureForFill);
//   - each statement's schema snapshot shows the table as that statement
//     left it (checkRenameSnapshots);
//   - the columns, with the new names, are the schema snapshot's, in its
//     order.
//
// The rows: the backup file's and the images of changes from before the
// statement carry the value under the old name, the images after it under
// the new one. Each row written takes the value from whichever of the two
// it has (renamedColumnsPlan.apply). A row with both, or with neither, is
// not one this plan describes, and stops the table.
//
// That needs each name to mean one column over the whole window, so a name
// used twice in it (a to b and then b to c, a swap) is refused, and so is a
// new name the backup already has.
//
// Not done:
//
//   - a column of the primary key or of a unique key: the fold keys the rows
//     of the file by the key's columns under their current names;
//   - a column whose stored values are read by the column's name at the time
//     of each change (BLOB, TEXT, JSON, BINARY, a spatial type, ENUM, SET:
//     eventDecoder). A change is read with the schema snapshot in effect at
//     its own time, to the second, and capture takes the statement's
//     snapshot when it reads the statement, so a change indexed around the
//     statement can carry one name and be read with the snapshot that has
//     the other. Its value would then reach the copy as it is stored, not as
//     the column's value;
//   - a window that also adds or drops a column, a system-versioned table.
//
// The CREATE TABLE is the backup's with the name changed on the column's own
// line. That is the whole of it only when no other line names the column:
// MySQL renames it in every index and constraint that has it. When a line
// does, the plan needs the definition capture recorded after the statement
// (#3757), and the table is refused without it.

// renamedColumn is one column renamed inside the window.
type renamedColumn struct {
	// From as the backup spells it: the name in the backup file and in the
	// images from before the statement.
	From string
	// To as the schema snapshot spells it: the name in the images after it.
	To string
}

// renamedColumnsPlan is how the columns renamed inside a window are written.
type renamedColumnsPlan struct {
	// CreateTableSQL is the backup's statement with the new names.
	CreateTableSQL string
	// FileColumns are the columns the backup file holds: the statement it
	// was written under.
	FileColumns []baseline.Column
	Columns     []renamedColumn
	// NeedsRecorded, when not "", says which other line of the backup's
	// CREATE TABLE names a renamed column: the plan's text is then not the
	// table's definition, and the one capture recorded must replace it.
	NeedsRecorded string
	from, to      map[string]bool
}

// hasFrom reports whether name is the old name of one of the plan's columns,
// as the backup spells it. A nil plan has none.
func (p *renamedColumnsPlan) hasFrom(name string) bool { return p != nil && p.from[name] }

// hasTo reports whether name is the new name of one of the plan's columns,
// as the schema snapshot spells it. A nil plan has none.
func (p *renamedColumnsPlan) hasTo(name string) bool { return p != nil && p.to[name] }

// names is the plan's columns for a message: "a to b, c to d".
func (p *renamedColumnsPlan) names() string {
	out := make([]string, len(p.Columns))
	for i, c := range p.Columns {
		out[i] = c.From + " to " + c.To
	}
	return strings.Join(out, ", ")
}

// apply returns row with each renamed column under its new name. The row
// handed in is not changed: it may be a change map's image. A row that has a
// column under both names, or under neither, is refused: no row of the
// window can, by what the plan proved.
func (p *renamedColumnsPlan) apply(row map[string]any) (map[string]any, error) {
	if p == nil {
		return row, nil
	}
	var out map[string]any
	for _, c := range p.Columns {
		v, old := row[c.From]
		_, cur := row[c.To]
		switch {
		case old && cur:
			return nil, fmt.Errorf("%w: a row has both %s and %s, and %s was renamed to %s since the backup", ErrSchemaChanged, c.From, c.To, c.From, c.To)
		case !old && !cur:
			return nil, fmt.Errorf("%w: a row has neither %s nor %s, and %s was renamed to %s since the backup", ErrSchemaChanged, c.From, c.To, c.From, c.To)
		case cur:
			continue
		}
		if out == nil {
			out = make(map[string]any, len(row))
			for k, val := range row {
				out[k] = val
			}
		}
		delete(out, c.From)
		out[c.To] = v
	}
	if out == nil {
		return row, nil
	}
	return out, nil
}

// explainRenamedColumns adds to a shape refusal why its renamed columns were
// not renamed in the copy. The refusal keeps its text and its
// ErrSchemaChanged tag.
func explainRenamedColumns(err error, why string) error {
	if err == nil || why == "" {
		return err
	}
	return fmt.Errorf("%w. The renamed column(s) are not renamed in the copy from the recorded ALTER TABLE: %s", err, why)
}

// planRenamedColumns returns how the columns renamed since the backup are
// written, or why they are not. "" with a nil plan says this is not a
// rename: no column is both gone and new, or no ALTER TABLE the window may
// hold only renames columns, and the refusal is planAddedColumns' to word.
func planRenamedColumns(ctx context.Context, in addedColumnsInput) (*renamedColumnsPlan, string) {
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
	inBaseline := map[string]bool{}
	gone, added := 0, 0
	for _, c := range cols {
		inBaseline[strings.ToLower(c.Name)] = true
		if !current[strings.ToLower(c.Name)] {
			gone++
		}
	}
	for name := range current {
		if !inBaseline[name] {
			added++
		}
	}
	if gone == 0 || added == 0 {
		return nil, ""
	}
	rows, err := loadWindowDDLs(ctx, in.DB, in.Schema, in.Table, in.Window)
	if err != nil {
		return nil, ""
	}
	w, err := windowWithUsableMark(ctx, in.DB, rows, in.Window)
	if err != nil {
		return nil, ""
	}
	renames := false
	for _, d := range rows {
		if w.place(d.destructiveDDL) == ddlOutside {
			continue
		}
		if _, _, ok := ddltext.RenamedColumns(d.Query, d.Schema); ok {
			renames = true
		}
	}
	if !renames {
		return nil, ""
	}
	st, why := readCaptureState(ctx, in.DB)
	if why != "" {
		return nil, why
	}
	switch st.flavor {
	case "mysql", "mariadb":
	case "postgres":
		return nil, ""
	default:
		return nil, fmt.Sprintf("the source's flavor is %q, not MySQL or MariaDB", st.flavor)
	}
	if in.SystemVersioned {
		return nil, "the table is system-versioned"
	}
	steps, why := placeWindowRenames(rows, w, in.Schema, in.Table)
	if why != "" {
		return nil, why
	}
	if why := captureForFill(st, w, in.Schema, in.Table); why != "" {
		return nil, why
	}
	plan, why := buildRenamedColumnsPlan(in.CreateSQL, in.Names, steps)
	if plan == nil {
		return nil, why
	}
	if why := checkRenameSnapshots(ctx, in.DB, in.CreateSQL, steps, in.Schema, in.Table); why != "" {
		return nil, why
	}
	return plan, ""
}

// windowRename is one recorded ALTER TABLE inside the window and the columns
// it renames, in the statement's order.
type windowRename struct {
	at        string
	cols      []ddltext.RenamedColumn
	snapshots []sql.NullInt64
}

// placeWindowRenames returns the recorded ALTER TABLEs that rename columns
// inside the window, in binlog order, or why the window cannot be read that
// way (placeWindowAlters).
func placeWindowRenames(rows []windowDDL, w DDLWindow, schema, table string) ([]windowRename, string) {
	placed, why := placeWindowAlters(rows, w, schema, table, func(q, defaultSchema string) (event.DDLTable, bool) {
		tbl, _, ok := ddltext.RenamedColumns(q, defaultSchema)
		return tbl, ok
	}, "rename columns")
	if why != "" {
		return nil, why
	}
	var out []windowRename
	seen := map[string]bool{}
	for _, p := range placed {
		_, cols, _ := ddltext.RenamedColumns(p.query, p.schema)
		for _, c := range cols {
			for _, name := range []string{c.From, c.To} {
				k := strings.ToLower(name)
				if seen[k] {
					return nil, fmt.Sprintf("the name %s is used by more than one rename in the window, so it did not mean one column over it", name)
				}
				seen[k] = true
			}
		}
		out = append(out, windowRename{at: p.at, cols: cols, snapshots: p.snapshots})
	}
	return out, ""
}

// namedByItsNameType says why a column of this type is not renamed in the
// copy, "" when it can be: the types whose stored values eventDecoder reads
// by the column's name (base64StoredKind, and ENUM and SET).
func namedByItsNameType(c metadata.ColumnMeta) string {
	dt := strings.ToLower(strings.TrimSpace(c.DataType))
	_, stored := base64StoredKind(dt)
	if !stored && dt != "enum" && dt != "set" {
		return ""
	}
	return fmt.Sprintf("%s is a %s column, and the stored values of one are read by the column's name at the time of each change", c.Name, strings.ToUpper(dt))
}

// buildRenamedColumnsPlan turns the window's renames into a plan against the
// backup's CREATE TABLE and the schema snapshot (names).
func buildRenamedColumnsPlan(createSQL string, names *metadata.TableMeta, steps []windowRename) (*renamedColumnsPlan, string) {
	cols, err := baseline.ParseSchemaText(createSQL)
	if err != nil {
		return nil, "the backup's CREATE TABLE cannot be read: " + err.Error()
	}
	spelled := make(map[string]string, len(cols))
	was := make(map[string]baseline.Column, len(cols))
	for _, c := range cols {
		spelled[strings.ToLower(c.Name)] = c.Name
		was[strings.ToLower(c.Name)] = c
	}
	snap := map[string]metadata.ColumnMeta{}
	var want []string
	for _, c := range names.Columns {
		if !c.IsGenerated {
			snap[strings.ToLower(c.Name)] = c
			want = append(want, strings.ToLower(c.Name))
		}
	}
	plan := &renamedColumnsPlan{FileColumns: cols, from: map[string]bool{}, to: map[string]bool{}}
	placed := map[string]bool{}
	for _, s := range steps {
		for _, r := range s.cols {
			from, to := strings.ToLower(r.From), strings.ToLower(r.To)
			as, ok := spelled[from]
			if !ok {
				return nil, fmt.Sprintf("%s is renamed in the window (ALTER TABLE at %s) and the backup does not have it", r.From, s.at)
			}
			if _, ok := spelled[to]; ok {
				return nil, fmt.Sprintf("%s is renamed to %s in the window (ALTER TABLE at %s) and the backup already has a column %s", r.From, r.To, s.at, r.To)
			}
			if _, ok := snap[from]; ok {
				return nil, fmt.Sprintf("%s is renamed in the window (ALTER TABLE at %s) and the schema snapshot still has it", r.From, s.at)
			}
			now, ok := snap[to]
			if !ok {
				return nil, fmt.Sprintf("%s is renamed to %s in the window (ALTER TABLE at %s) and the schema snapshot has no column %s", r.From, r.To, s.at, r.To)
			}
			if why := namedByItsNameType(now); why != "" {
				return nil, why
			}
			if r.Definition != "" {
				if why := changeKeepsDefinition(was[from], r.Definition); why != "" {
					return nil, fmt.Sprintf("%s is renamed to %s by CHANGE COLUMN (ALTER TABLE at %s), and %s", r.From, r.To, s.at, why)
				}
				// CHANGE wrote the whole definition again: a default, a
				// comment or a character set may differ from the backup's
				// line, and only the definition capture recorded says.
				if plan.NeedsRecorded == "" {
					plan.NeedsRecorded = fmt.Sprintf("%s was renamed by CHANGE COLUMN, which writes the column's definition again", r.From)
				}
			}
			placed[from] = true
			plan.from[as], plan.to[now.Name] = true, true
			plan.Columns = append(plan.Columns, renamedColumn{From: as, To: now.Name})
		}
	}
	var unplaced []string
	for _, c := range cols {
		if k := strings.ToLower(c.Name); !placed[k] {
			if _, ok := snap[k]; !ok {
				unplaced = append(unplaced, c.Name)
			}
		}
	}
	if len(unplaced) > 0 {
		return nil, "no ALTER TABLE recorded inside the window renames " + strings.Join(unplaced, ", ")
	}
	out, why := withRenamedColumnLines(createSQL, plan.Columns)
	if why != "" {
		return nil, why
	}
	newCols, err := baseline.ParseSchemaText(out)
	if err != nil {
		return nil, "the CREATE TABLE with the new names cannot be read: " + err.Error()
	}
	var got []string
	for _, c := range newCols {
		got = append(got, strings.ToLower(c.Name))
	}
	if strings.Join(got, ",") != strings.Join(want, ",") {
		return nil, fmt.Sprintf("the columns would be %s, and the schema snapshot has %s",
			strings.Join(got, ", "), strings.Join(want, ", "))
	}
	plan.CreateTableSQL = out
	// The other lines that name a renamed column by its old name: a key, a
	// constraint, a generated column's expression, the partitioning.
	body := strings.SplitN(out, "\n", 2)
	if len(body) == 2 {
		for _, line := range strings.Split(body[1], "\n") {
			// What follows the line's first parenthesis: before it comes
			// the name of the key or the constraint, which may be a
			// renamed column's and says nothing about it.
			_, inside, _ := strings.Cut(strings.ToLower(line), "(")
			for _, c := range plan.Columns {
				if !strings.Contains(inside, "`"+strings.ToLower(strings.ReplaceAll(c.From, "`", "``"))+"`") {
					continue
				}
				head := strings.ToUpper(strings.TrimSpace(line))
				// The fold keys the file's rows by the key's columns under
				// the names they have now, and the file has the old ones.
				if strings.HasPrefix(head, "PRIMARY") {
					return nil, c.From + " is part of the primary key"
				}
				// A unique key over NOT NULL columns is what tells rows
				// apart in a table with no primary key.
				if strings.HasPrefix(head, "UNIQUE") {
					return nil, c.From + " is part of a unique key"
				}
				// Comparing two definitions leaves the partitioning out,
				// so a recorded definition is no proof of it.
				if strings.HasPrefix(head, "/*!") || strings.HasPrefix(head, "PARTITION") {
					return nil, c.From + " is named by the table's partitioning"
				}
				if plan.NeedsRecorded == "" {
					plan.NeedsRecorded = fmt.Sprintf("%s is named by another line of the table's definition (%s)", c.From, strings.TrimSuffix(strings.TrimSpace(line), ","))
				}
			}
		}
	}
	return plan, ""
}

// changeKeepsDefinition says why the definition a CHANGE COLUMN wrote is not
// known to leave the column's values as they were, "" when it is: the same
// type and the same NULL-ness as the backup's column c, read by the rules
// of an added column's definition, and no move. The rest of the definition
// (a default, a comment, the character set a definition that names none
// takes from the table) is the recorded definition's to show.
func changeKeepsDefinition(c baseline.Column, definition string) string {
	d, why := parseColumnDefinition(definition)
	if why != "" {
		return why
	}
	if d.first || d.after != "" {
		return "the statement also moves the column (FIRST or AFTER)"
	}
	if from, to := baseline.ComparableColumnType(c.DeclaredType), baseline.ComparableColumnType(d.declared); from != to {
		return fmt.Sprintf("the statement also changes its type (%s to %s)", from, to)
	}
	if c.NotNull != d.notNull {
		return "the statement also changes whether it can be NULL"
	}
	return ""
}

// withRenamedColumnLines returns createSQL with each renamed column's line
// under its new name, the rest of the line as it was. It reads the layout
// SHOW CREATE TABLE prints, one column per line, and refuses any other.
func withRenamedColumnLines(createSQL string, renames []renamedColumn) (string, string) {
	const layout = "the backup's CREATE TABLE is not laid out one column per line"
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
		return "", layout
	}
	end := head + 1
	for end < len(lines) && columnLineRe.MatchString(lines[end]) {
		end++
	}
	if end == head+1 || end >= len(lines) || !bodyEndLine(lines[end]) {
		return "", layout
	}
	to := map[string]string{}
	for _, r := range renames {
		to[strings.ToLower(r.From)] = r.To
	}
	out := append([]string{}, lines...)
	found := 0
	for i := head + 1; i < end; i++ {
		m := columnLineRe.FindStringSubmatchIndex(lines[i])
		if m == nil {
			continue
		}
		name, ok := to[strings.ToLower(lines[i][m[2]:m[3]])]
		if !ok {
			continue
		}
		found++
		out[i] = lines[i][:m[2]] + strings.ReplaceAll(name, "`", "``") + lines[i][m[3]:]
	}
	if found != len(to) {
		return "", "a renamed column has no line in the backup's CREATE TABLE"
	}
	return strings.Join(out, "\n"), ""
}

// checkRenameSnapshots says why the schema snapshots recorded with the
// window's renames rule the plan out, "" when they do not: checkAddSnapshots'
// rule, for columns that change name. Each snapshot must show the backup's
// columns with the renames up to and including its statement.
func checkRenameSnapshots(ctx context.Context, db *sql.DB, createSQL string, steps []windowRename, schema, table string) string {
	resolvers := map[int64]*metadata.Resolver{}
	var done []renamedColumn
	for _, s := range steps {
		for _, c := range s.cols {
			done = append(done, renamedColumn{From: c.From, To: c.To})
		}
		want, why := withRenamedColumnLines(createSQL, done)
		if why != "" {
			return why
		}
		if why := snapshotsShowStatement(ctx, db, resolvers, s.at, s.snapshots, want, schema, table); why != "" {
			return why
		}
	}
	return ""
}

// snapshotsShowStatement says why the schema snapshots capture took at one
// ALTER TABLE do not show the table as want, the CREATE TABLE that statement
// left, "" when each does. resolvers keeps the snapshots read, by id, over
// the statements of one window.
func snapshotsShowStatement(ctx context.Context, db *sql.DB, resolvers map[int64]*metadata.Resolver, at string, snapshots []sql.NullInt64, want, schema, table string) string {
	wantCols, err := baseline.ParseSchemaText(want)
	if err != nil {
		return "the CREATE TABLE after the ALTER TABLE at " + at + " cannot be read: " + err.Error()
	}
	for _, id := range snapshots {
		if !id.Valid || id.Int64 <= 0 {
			return fmt.Sprintf("capture took no schema snapshot when it read the ALTER TABLE at %s", at)
		}
		r, ok := resolvers[id.Int64]
		if !ok {
			r, err = metadata.NewResolver(db, int(id.Int64))
			if err != nil {
				return fmt.Sprintf("schema snapshot %d, taken at the ALTER TABLE at %s, could not be read: %v", id.Int64, at, err)
			}
			resolvers[id.Int64] = r
		}
		tm, err := r.Resolve(schema, table)
		if err != nil {
			return fmt.Sprintf("schema snapshot %d, taken at the ALTER TABLE at %s, does not describe the table", id.Int64, at)
		}
		if why := snapshotShowsShape(want, wantCols, tm, schema, table); why != "" {
			return fmt.Sprintf("schema snapshot %d, taken when capture read the ALTER TABLE at %s, does not show the table as that statement left it (%s): capture was behind the source, and rows changed after the statement may be missing from the index",
				id.Int64, at, why)
		}
	}
	return ""
}
