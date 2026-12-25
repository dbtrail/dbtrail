package reconstruct

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/ddltext"
	"github.com/dbtrail/dbtrail/internal/event"
	"github.com/dbtrail/dbtrail/internal/metadata"
)

// A column dropped since the backup (#3749) used to refuse the table in a
// snapshot update, and a refused table is read again from the source. The
// update can drop it from the copy on its own: there is no value to prove,
// only that the statement did nothing else and that the index holds every
// row change around it. It is the added-columns fill (#3520) with the
// direction turned, and it borrows that one's proofs:
//
//   - every statement the window holds for the table is an ALTER TABLE that
//     only drops columns (ddltext.DroppedColumns), placed by binlog position
//     after the backup and at or before the update's cut (placeWindowAlters);
//   - capture has saved its position past the cut and dropped no row change
//     of the table since the backup (captureForFill);
//   - each statement's schema snapshot shows the table as that statement
//     left it (checkDropSnapshots), which rules out a capture that read the
//     statement late and decoded the rows after it with another shape;
//   - the columns left are the schema snapshot's, in its order.
//
// Not done: a dropped column of the primary key (the key changes), a window
// that also adds a column, MariaDB, a system-versioned table. The rows need
// no work: the writer writes the columns of the new CREATE TABLE and leaves
// every other key of a row out, the file's values and the images from before
// the DROP alike.
//
// The CREATE TABLE is the backup's with the dropped columns' lines taken
// out. That is the whole of it only when no other line names a dropped
// column: MySQL takes a dropped column out of every index that has it, and
// drops an index left with none. When a line does, the plan needs the
// definition capture recorded after the statement (#3757), and the table is
// refused without it.

// droppedColumnsPlan is how the columns dropped inside a window leave the
// copy.
type droppedColumnsPlan struct {
	// CreateTableSQL is the backup's statement without the dropped columns.
	CreateTableSQL string
	// FileColumns are the columns the backup file holds: the statement it
	// was written under.
	FileColumns []baseline.Column
	// Columns are the dropped ones, as the backup spells them.
	Columns []string
	// NeedsRecorded, when not "", says which other line of the backup's
	// CREATE TABLE names a dropped column: the plan's text is then not the
	// table's definition, and the one capture recorded must replace it.
	NeedsRecorded string
	byName        map[string]bool
}

// has reports whether name is one of the plan's columns. A nil plan has none.
func (p *droppedColumnsPlan) has(name string) bool {
	return p != nil && p.byName[strings.ToLower(name)]
}

func (p *droppedColumnsPlan) names() string { return strings.Join(p.Columns, ", ") }

// explainDroppedColumns adds to a shape refusal why its dropped columns were
// not taken out of the copy. The refusal keeps its text and its
// ErrSchemaChanged tag.
func explainDroppedColumns(err error, why string) error {
	if err == nil || why == "" {
		return err
	}
	return fmt.Errorf("%w. The dropped column(s) are not taken out of the copy from the recorded ALTER TABLE: %s", err, why)
}

// planDroppedColumns returns how the columns dropped since the backup leave
// the copy, or why they do not. ("" with a nil plan: nothing was dropped, or
// a column was added as well and planAddedColumns has said so.)
func planDroppedColumns(ctx context.Context, in addedColumnsInput) (*droppedColumnsPlan, string) {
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
	gone := false
	for _, c := range cols {
		inBaseline[strings.ToLower(c.Name)] = true
		if !current[strings.ToLower(c.Name)] {
			gone = true
		}
	}
	if !gone {
		return nil, ""
	}
	for name := range current {
		if !inBaseline[name] {
			return nil, ""
		}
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
	drops, why := placeWindowDrops(rows, w, in.Schema, in.Table)
	if why != "" {
		return nil, why
	}
	if why := captureForFill(st, w, in.Schema, in.Table); why != "" {
		return nil, why
	}
	plan, why := buildDroppedColumnsPlan(in.CreateSQL, in.Names, drops)
	if plan == nil {
		return nil, why
	}
	if why := checkDropSnapshots(ctx, in.DB, in.CreateSQL, drops, in.Schema, in.Table); why != "" {
		return nil, why
	}
	return plan, ""
}

// windowDrop is one recorded ALTER TABLE inside the window and the columns it
// drops, in the statement's order.
type windowDrop struct {
	at        string
	cols      []string
	snapshots []sql.NullInt64
}

// placeWindowDrops returns the recorded ALTER TABLEs that drop columns inside
// the window, in binlog order, or why the window cannot be read that way
// (placeWindowAlters).
func placeWindowDrops(rows []windowDDL, w DDLWindow, schema, table string) ([]windowDrop, string) {
	placed, why := placeWindowAlters(rows, w, schema, table, func(q, defaultSchema string) (event.DDLTable, bool) {
		tbl, _, ok := ddltext.DroppedColumns(q, defaultSchema)
		return tbl, ok
	}, "drop columns")
	if why != "" {
		return nil, why
	}
	var drops []windowDrop
	seen := map[string]bool{}
	for _, p := range placed {
		_, cols, _ := ddltext.DroppedColumns(p.query, p.schema)
		for _, c := range cols {
			k := strings.ToLower(c)
			if seen[k] {
				return nil, fmt.Sprintf("%s is dropped more than once in the window, so it was added in between", c)
			}
			seen[k] = true
		}
		drops = append(drops, windowDrop{at: p.at, cols: cols, snapshots: p.snapshots})
	}
	return drops, ""
}

// buildDroppedColumnsPlan turns the window's DROPs into a plan against the
// backup's CREATE TABLE and the schema snapshot (names).
func buildDroppedColumnsPlan(createSQL string, names *metadata.TableMeta, drops []windowDrop) (*droppedColumnsPlan, string) {
	cols, err := baseline.ParseSchemaText(createSQL)
	if err != nil {
		return nil, "the backup's CREATE TABLE cannot be read: " + err.Error()
	}
	spelled := make(map[string]string, len(cols))
	for _, c := range cols {
		spelled[strings.ToLower(c.Name)] = c.Name
	}
	snap := map[string]bool{}
	var want []string
	for _, c := range names.Columns {
		if !c.IsGenerated {
			snap[strings.ToLower(c.Name)] = true
			want = append(want, strings.ToLower(c.Name))
		}
	}
	plan := &droppedColumnsPlan{FileColumns: cols, byName: map[string]bool{}}
	for _, d := range drops {
		for _, name := range d.cols {
			k := strings.ToLower(name)
			as, ok := spelled[k]
			if !ok {
				return nil, fmt.Sprintf("%s is dropped in the window (ALTER TABLE at %s) and the backup does not have it", name, d.at)
			}
			if snap[k] {
				return nil, fmt.Sprintf("%s is dropped in the window (ALTER TABLE at %s) and the schema snapshot still has it", name, d.at)
			}
			plan.byName[k] = true
			plan.Columns = append(plan.Columns, as)
		}
	}
	var unplaced []string
	for _, c := range cols {
		if k := strings.ToLower(c.Name); !snap[k] && !plan.byName[k] {
			unplaced = append(unplaced, c.Name)
		}
	}
	if len(unplaced) > 0 {
		return nil, "no ALTER TABLE recorded inside the window drops " + strings.Join(unplaced, ", ")
	}
	out, why := withoutColumnLines(createSQL, plan.Columns)
	if why != "" {
		return nil, why
	}
	newCols, err := baseline.ParseSchemaText(out)
	if err != nil {
		return nil, "the CREATE TABLE without the dropped columns cannot be read: " + err.Error()
	}
	var got []string
	for _, c := range newCols {
		got = append(got, strings.ToLower(c.Name))
	}
	if strings.Join(got, ",") != strings.Join(want, ",") {
		return nil, fmt.Sprintf("the columns left would be %s, and the schema snapshot has %s",
			strings.Join(got, ", "), strings.Join(want, ", "))
	}
	plan.CreateTableSQL = out
	// The other lines that name a dropped column: a key, a constraint, a
	// generated column's expression, the partitioning.
	body := strings.SplitN(out, "\n", 2)
	if len(body) == 2 {
		for _, line := range strings.Split(body[1], "\n") {
			// What follows the line's first parenthesis: before it comes
			// the name of the key or the constraint, which may be a
			// dropped column's and says nothing about it.
			_, inside, _ := strings.Cut(strings.ToLower(line), "(")
			for _, name := range plan.Columns {
				if !strings.Contains(inside, "`"+strings.ToLower(strings.ReplaceAll(name, "`", "``"))+"`") {
					continue
				}
				head := strings.ToUpper(strings.TrimSpace(line))
				if strings.HasPrefix(head, "PRIMARY") {
					return nil, name + " is part of the primary key"
				}
				// A unique key over NOT NULL columns is what tells rows
				// apart in a table with no primary key, and the changes
				// indexed before the statement carry the key it had then.
				if strings.HasPrefix(head, "UNIQUE") {
					return nil, name + " is part of a unique key"
				}
				// MySQL refuses to drop a column the partitioning uses.
				// Should a line of it name one all the same, a recorded
				// definition is no proof: comparing two definitions leaves
				// the partitioning out.
				if strings.HasPrefix(head, "/*!") || strings.HasPrefix(head, "PARTITION") {
					return nil, name + " is named by the table's partitioning"
				}
				if plan.NeedsRecorded == "" {
					plan.NeedsRecorded = fmt.Sprintf("%s is named by another line of the table's definition (%s)", name, strings.TrimSuffix(strings.TrimSpace(line), ","))
				}
			}
		}
	}
	return plan, ""
}

// withoutColumnLines returns createSQL without the lines of the named
// columns. It reads the layout SHOW CREATE TABLE prints, one column per
// line, and refuses any other, and a table left with no column.
func withoutColumnLines(createSQL string, names []string) (string, string) {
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
	drop := map[string]bool{}
	for _, n := range names {
		drop[strings.ToLower(n)] = true
	}
	out := append([]string{}, lines[:head+1]...)
	kept, found := 0, 0
	for i := head + 1; i < end; i++ {
		if m := columnLineRe.FindStringSubmatch(lines[i]); m != nil && drop[strings.ToLower(m[1])] {
			found++
			continue
		}
		kept++
		out = append(out, lines[i])
	}
	if found != len(drop) {
		return "", "a dropped column has no line in the backup's CREATE TABLE"
	}
	if kept == 0 {
		return "", "every column of the backup's CREATE TABLE is dropped"
	}
	// The last line of the body takes no comma: it does when the column
	// that closed the body is gone and nothing but ")" follows.
	if strings.HasPrefix(strings.TrimSpace(lines[end]), ")") {
		last := len(out) - 1
		out[last] = strings.TrimSuffix(strings.TrimRight(out[last], " "), ",")
	}
	return strings.Join(append(out, lines[end:]...), "\n"), ""
}

// checkDropSnapshots says why the schema snapshots recorded with the
// window's DROPs rule the plan out, "" when they do not: checkAddSnapshots'
// rule, for columns that leave. Each snapshot must show the backup's columns
// less the ones dropped up to and including its statement.
func checkDropSnapshots(ctx context.Context, db *sql.DB, createSQL string, drops []windowDrop, schema, table string) string {
	resolvers := map[int64]*metadata.Resolver{}
	var gone []string
	for _, d := range drops {
		gone = append(gone, d.cols...)
		want, why := withoutColumnLines(createSQL, gone)
		if why != "" {
			return why
		}
		wantCols, err := baseline.ParseSchemaText(want)
		if err != nil {
			return "the CREATE TABLE after the ALTER TABLE at " + d.at + " cannot be read: " + err.Error()
		}
		for _, id := range d.snapshots {
			if !id.Valid || id.Int64 <= 0 {
				return fmt.Sprintf("capture took no schema snapshot when it read the ALTER TABLE at %s", d.at)
			}
			r, ok := resolvers[id.Int64]
			if !ok {
				r, err = metadata.NewResolver(db, int(id.Int64))
				if err != nil {
					return fmt.Sprintf("schema snapshot %d, taken at the ALTER TABLE at %s, could not be read: %v", id.Int64, d.at, err)
				}
				resolvers[id.Int64] = r
			}
			tm, err := r.Resolve(schema, table)
			if err != nil {
				return fmt.Sprintf("schema snapshot %d, taken at the ALTER TABLE at %s, does not describe the table", id.Int64, d.at)
			}
			if why := snapshotShowsShape(want, wantCols, tm, schema, table); why != "" {
				return fmt.Sprintf("schema snapshot %d, taken when capture read the ALTER TABLE at %s, does not show the table as that statement left it (%s): capture was behind the source, and rows changed after the statement may be missing from the index",
					id.Int64, d.at, why)
			}
		}
	}
	return ""
}
