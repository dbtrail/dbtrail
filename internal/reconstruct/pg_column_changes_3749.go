package reconstruct

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/metadata"
)

// Columns dropped, renamed or widened on a PostgreSQL table since its copy
// was read (#3749).
//
// The counterpart of pg_added_columns_3533.go for the other column changes
// the MySQL fold applies to a copy instead of reading the table again
// (dropped_columns_3749.go, renamed_columns_3749.go,
// widened_columns_3749.go). PostgreSQL's change stream carries no DDL text;
// what proves the change is the source's catalog, read by the scheduled
// update (WithPGSourceShapes):
//
//   - pg_attribute.attnum is never given to another column, so a column of
//     the source with the attnum of one of the copy's IS that column,
//     whatever its name and type are now, and an attnum of the copy the
//     source no longer has is a dropped column. A column dropped and added
//     again under its name has a new attnum, and refuses.
//   - A copy holds every value as the text PostgreSQL prints for it. A type
//     change is applied only between types that print every value the same
//     (pgSameText), so the copy's rows and the changes captured before the
//     ALTER are already the rows of the new type.
//
// The shapes the stream recorded place the change inside the window, the way
// they place an ADD: every one of them must be made of the copy's columns as
// they were or as they are now, and one must be the source's (a change of the
// table reached capture after the ALTER and before the update's cut).
//
// Rows are then written the way the MySQL merge writes them: a dropped
// column is left out, a renamed one is written under its new name whichever
// name the row has it under (renamedColumnsPlan.apply), and a widened one as
// it is.
//
// What refuses, as today (the update then takes a full read of the table):
// a different OID, a copy without column positions, a column the copy does
// not have (an ADD beside the change: pg_added_columns_3533.go fills in
// columns only when nothing else changed), a dropped, renamed or retyped
// column of the primary key, a type change outside pgSameText, a new name
// the copy has for another column, two names of the copy that differ only by
// case, a table with generated columns (their expressions name columns, and
// the copy records them as text), a streamed shape inside the window that
// mixes the two (renamed and not yet retyped), no streamed shape inside the
// window that is the source's, and a change of the window that left a large
// value as it was (it is looked up in the copy by a name that may have
// changed).

// pgColumnChanges is what planPGColumnChanges proves beyond a pgAddedPlan's
// relation and key.
type pgColumnChanges struct {
	dropped *droppedColumnsPlan
	renamed *renamedColumnsPlan
	retyped []string
}

// said is the plan for a log line: "dropped a, b; renamed c to d; widened e".
func (p *pgColumnChanges) said() string {
	var parts []string
	if p.dropped != nil {
		parts = append(parts, "dropped "+p.dropped.names())
	}
	if p.renamed != nil {
		parts = append(parts, "renamed "+p.renamed.names())
	}
	if len(p.retyped) > 0 {
		parts = append(parts, "widened "+strings.Join(p.retyped, ", "))
	}
	return strings.Join(parts, "; ")
}

// PostgreSQL type OIDs pgSameText reads.
const (
	pgOIDInt2    = 21
	pgOIDInt4    = 23
	pgOIDInt8    = 20
	pgOIDText    = 25
	pgOIDVarchar = 1043
	pgOIDNumeric = 1700
)

// pgSameText reports whether every value of the type from prints, under the
// type to, the text it printed before: a wider integer, a longer or unbound
// varchar, varchar to text, and a numeric with more digits before the point
// and the same number after it. A numeric of unbound scale is not one of
// them in either direction: the digits after the point it prints are each
// value's own.
func pgSameText(from, to baseline.PGColumn) bool {
	rank := map[uint32]int{pgOIDInt2: 1, pgOIDInt4: 2, pgOIDInt8: 3}
	switch {
	case rank[from.TypeOID] != 0 && rank[to.TypeOID] != 0:
		return rank[to.TypeOID] > rank[from.TypeOID]
	case from.TypeOID == pgOIDVarchar && to.TypeOID == pgOIDVarchar:
		// The modifier is the length plus 4; -1 is no limit.
		return from.TypeMod >= 0 && (to.TypeMod == -1 || to.TypeMod > from.TypeMod)
	case from.TypeOID == pgOIDVarchar && to.TypeOID == pgOIDText:
		return to.TypeMod == -1
	case from.TypeOID == pgOIDNumeric && to.TypeOID == pgOIDNumeric:
		if from.TypeMod < 4 || to.TypeMod < 4 {
			return false
		}
		// The modifier is ((precision << 16) | scale) + 4.
		fp, fs := (from.TypeMod-4)>>16, (from.TypeMod-4)&0xffff
		tp, ts := (to.TypeMod-4)>>16, (to.TypeMod-4)&0xffff
		return fs == ts && tp > fp
	}
	return false
}

// planPGColumnChanges says whether schema.table's copy (rel) can be brought
// to the source's columns by leaving out the columns dropped since it was
// read, renaming the renamed ones and keeping the widened ones as they are,
// and how. why is the reason it cannot; "" with a plan, and with neither
// when the difference is not of this kind (a column the copy does not have).
func planPGColumnChanges(ctx context.Context, schema, table string, rel baseline.PGRelation, floor, cut uint64, shapes []metadata.PGShape) (*pgAddedPlan, *pgColumnChanges, string) {
	now, ok := PGSourceShapesIn(ctx)[PGTableName{schema, table}]
	if !ok {
		return nil, nil, "the source's columns were not read"
	}
	if now.OID != rel.OID {
		return nil, nil, "the table on the source is another one (dropped and created again)"
	}
	byOrd := make(map[int]baseline.PGColumn, len(now.Columns))
	for _, c := range now.Columns {
		if c.Ordinal == 0 {
			return nil, nil, "the source did not say its column positions"
		}
		byOrd[c.Ordinal] = c
	}
	fileOrd, lower := map[int]bool{}, map[string]bool{}
	last := 0
	for _, c := range rel.Columns {
		if c.Ordinal == 0 {
			return nil, nil, "the copy records no column positions (taken by a version before them)"
		}
		if c.Ordinal <= last {
			return nil, nil, "the copy's columns are not in the order of their positions"
		}
		last = c.Ordinal
		fileOrd[c.Ordinal] = true
		if k := strings.ToLower(c.Name); lower[k] {
			return nil, nil, fmt.Sprintf("two columns of the copy are named %s but for the case", c.Name)
		} else {
			lower[k] = true
		}
	}
	for _, c := range now.Columns {
		if !fileOrd[c.Ordinal] {
			// An ADD, alone or beside another change: not this plan's.
			return nil, nil, ""
		}
	}
	if len(rel.Generated) > 0 {
		return nil, nil, "the table has generated columns, whose expressions name its columns"
	}
	fileName := make(map[string]bool, len(rel.Columns))
	for _, c := range rel.Columns {
		fileName[c.Name] = true
	}
	changes := &pgColumnChanges{}
	dropped := &droppedColumnsPlan{byName: map[string]bool{}}
	renamed := &renamedColumnsPlan{from: map[string]bool{}, to: map[string]bool{}}
	// final is each of the copy's columns as the source has it now; nil
	// for a dropped one.
	final := make([]*baseline.PGColumn, len(rel.Columns))
	newRel := rel
	newRel.Columns = nil
	for i, c := range rel.Columns {
		inKey := slices.Contains(rel.PrimaryKey, c.Name)
		n, kept := byOrd[c.Ordinal]
		if !kept {
			if inKey {
				return nil, nil, fmt.Sprintf("the dropped column %s is in the primary key", c.Name)
			}
			dropped.Columns = append(dropped.Columns, c.Name)
			dropped.byName[strings.ToLower(c.Name)] = true
			continue
		}
		out := c
		if n.Name != c.Name {
			switch {
			case inKey:
				return nil, nil, fmt.Sprintf("the renamed column %s is in the primary key", c.Name)
			case fileName[n.Name]:
				return nil, nil, fmt.Sprintf("column %s was renamed to %s, a name the copy has for another column", c.Name, n.Name)
			}
			renamed.Columns = append(renamed.Columns, renamedColumn{From: c.Name, To: n.Name})
			renamed.from[c.Name], renamed.to[n.Name] = true, true
			out.Name = n.Name
		}
		if n.TypeOID != c.TypeOID || n.TypeMod != c.TypeMod {
			switch {
			case inKey:
				return nil, nil, fmt.Sprintf("the retyped column %s is in the primary key", c.Name)
			case !pgSameText(c, n):
				return nil, nil, fmt.Sprintf("column %s changed from %s to %s, which is not a change that leaves every value's text as it was", c.Name, pgTypeSaid(c), pgTypeSaid(n))
			}
			changes.retyped = append(changes.retyped, n.Name)
			out.TypeOID, out.TypeMod, out.Type = n.TypeOID, n.TypeMod, n.Type
		}
		final[i] = &out
		newRel.Columns = append(newRel.Columns, out)
	}
	if len(dropped.Columns) > 0 {
		changes.dropped = dropped
	}
	if len(renamed.Columns) > 0 {
		changes.renamed = renamed
	}
	if changes.dropped == nil && changes.renamed == nil && len(changes.retyped) == 0 {
		return nil, nil, "no column was dropped, renamed or widened"
	}
	if len(newRel.Columns) == 0 {
		return nil, nil, "every column of the copy was dropped"
	}
	key, why := pgChangedShapesInWindow(schema, table, rel, final, changes, floor, cut, shapes)
	if why != "" {
		return nil, nil, why
	}
	text, err := newRel.Encode()
	if err == nil {
		_, _, err = baseline.ParsePGRelation(text)
	}
	if err != nil {
		return nil, nil, "the new shape does not read back: " + err.Error()
	}
	return &pgAddedPlan{relation: text, key: key}, changes, ""
}

// pgTypeSaid is a column's type for a message.
func pgTypeSaid(c baseline.PGColumn) string {
	if c.Type != "" {
		return c.Type
	}
	return fmt.Sprintf("type %d (modifier %d)", c.TypeOID, c.TypeMod)
}

// pgChangedShapesInWindow checks the shapes the stream recorded of the table
// from floor up to cut, the way pgAddedShapesInWindow does, except that each
// of the copy's columns may be in a shape as the copy has it, as the source
// has it now (final), or, when dropped, not at all. At least one shape must
// be the source's: what places the change before the cut. key is the
// primary key every shape names; a changed column in it refuses.
func pgChangedShapesInWindow(schema, table string, rel baseline.PGRelation, final []*baseline.PGColumn, changes *pgColumnChanges, floor, cut uint64, shapes []metadata.PGShape) (key []string, why string) {
	keyed, full := false, false
	for _, s := range shapes {
		r := s.Relation
		if r.SeenLSN >= cut && r.SeenLSN != 0 {
			continue
		}
		sameName := r.Schema == schema && r.Table == table
		mine := r.OID == rel.OID || (r.OID == 0 && sameName)
		if !mine && !sameName {
			continue
		}
		if r.SeenLSN < floor && !inEffectAtFloor(shapes, s, floor, schema, table, rel.OID) {
			continue
		}
		if !mine {
			return nil, "a different table held the name inside the window"
		}
		if !sameName {
			return nil, fmt.Sprintf("the table was renamed to %s.%s inside the window", r.Schema, r.Table)
		}
		isFinal, ok := pgShapeBetween(rel.Columns, final, r.Columns)
		if !ok {
			return nil, "a shape the stream recorded inside the window is neither the copy's nor the source's, column by column"
		}
		full = full || isFinal
		pk := pgKeyOf(r.Columns)
		for _, name := range pk {
			if changes.dropped.has(name) || changes.renamed.hasFrom(name) || changes.renamed.hasTo(name) || slices.Contains(changes.retyped, name) {
				return nil, fmt.Sprintf("column %s is in the primary key", name)
			}
		}
		if keyed && !slices.Equal(pk, key) {
			return nil, "the primary key changed inside the window"
		}
		key, keyed = pk, true
	}
	if !full {
		return nil, "no change of the table after the ALTER reached capture before the update's cut, so the ALTER is not placed inside the window"
	}
	return key, ""
}

// pgShapeBetween reports whether seen (a streamed shape, generated columns
// left out) is made of the copy's columns (file), each as the copy has it
// or as the source has it now (final, aligned with file; nil for a dropped
// column, which a shape may also leave out), in the copy's order. isFinal:
// it is the source's, column for column.
func pgShapeBetween(file []baseline.PGColumn, final []*baseline.PGColumn, seen []metadata.PGRelationColumn) (isFinal, ok bool) {
	var cols []metadata.PGRelationColumn
	for _, c := range seen {
		if !c.IsGenerated {
			cols = append(cols, c)
		}
	}
	same := func(c metadata.PGRelationColumn, w baseline.PGColumn) bool {
		return c.Name == w.Name && c.TypeOID == w.TypeOID && c.TypeMod == w.TypeMod
	}
	i := 0
	for j, f := range file {
		switch {
		case i < len(cols) && same(cols[i], f):
			i++
		case final[j] != nil && i < len(cols) && same(cols[i], *final[j]):
			i++
		case final[j] == nil:
		default:
			return false, false
		}
	}
	if i != len(cols) {
		return false, false
	}
	i = 0
	for _, f := range final {
		if f == nil {
			continue
		}
		if i >= len(cols) || !same(cols[i], *f) {
			return false, true
		}
		i++
	}
	return i == len(cols), true
}

// explainPGColumnChanges adds to the source-shape refusal why the column
// changes were not applied to the copy. The refusal keeps its text.
func explainPGColumnChanges(err error, why string) error {
	if why == "" {
		return err
	}
	return fmt.Errorf("%w (the change of columns is not applied to the copy: %s)", err, why)
}

// pgPublishedNames is the columns a PostgreSQL merge writes, from the ones
// its file holds: without the dropped ones, the renamed ones under their new
// names, and the added ones after them.
func pgPublishedNames(file []string, in mergeInput) []string {
	if in.Added == nil && in.Dropped == nil && in.Renamed == nil {
		return file
	}
	to := map[string]string{}
	if in.Renamed != nil {
		for _, c := range in.Renamed.Columns {
			to[c.From] = c.To
		}
	}
	names := make([]string, 0, len(file))
	for _, n := range file {
		switch {
		case in.Dropped.has(n):
		case to[n] != "":
			names = append(names, to[n])
		default:
			names = append(names, n)
		}
	}
	if in.Added != nil {
		for _, c := range in.Added.Columns {
			names = append(names, c.Name)
		}
	}
	return names
}

// droppedPlan is the plan the merge leaves columns out with; nil without one.
func (p *pgColumnChanges) droppedPlan() *droppedColumnsPlan {
	if p == nil {
		return nil
	}
	return p.dropped
}

// renamedPlan is the plan the merge renames columns with; nil without one.
func (p *pgColumnChanges) renamedPlan() *renamedColumnsPlan {
	if p == nil {
		return nil
	}
	return p.renamed
}
