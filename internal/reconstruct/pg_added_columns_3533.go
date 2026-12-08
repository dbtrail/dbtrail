package reconstruct

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/metadata"
)

// Columns added to a PostgreSQL table since its copy was read (#3533).
//
// The MySQL fold fills in a column an ALTER TABLE ... ADD COLUMN added inside
// the window (#3520, added_columns_3520.go) instead of refusing the table and
// sending the update to a full read of the source. This is the PostgreSQL
// counterpart, on its own: PostgreSQL's change stream carries no DDL text, so
// what proves the value of the rows older than the ADD is the source's own
// catalog, read by the scheduled update (WithPGSourceShapes), and the shapes
// the stream recorded place the ADD inside the window.
//
// The value rows older than the ADD hold:
//
//   - pg_attribute.atthasmissing set: PostgreSQL keeps the value of a
//     constant default once (attmissingval) and every row stored before the
//     ADD reads it. A rewrite of the table (an ALTER that rewrites it)
//     clears it, so while it is set no rewrite has changed those rows. Only
//     types whose text does not depend on a session setting are filled this
//     way (pgFillTypes); others refuse.
//   - No missing value, and the table's relfilenode unchanged since the
//     copy's rows were read (PGRelation.RelFileNode): the ADD did not
//     rewrite the table, so it gave the old rows no value: NULL. An ADD with
//     a volatile default (random(), now(), a sequence) rewrites the table,
//     which changes the relfilenode, and refuses. A NOT NULL column refuses
//     too (such an ADD only succeeds on an empty table, and proves nothing
//     about a copy with rows).
//
// Rows changed after the ADD carry the column in their images; rows changed
// before it, and every row no change touched, get the value above
// (addedColumnsPlan.fill, the same one the MySQL merge uses).
//
// What refuses, as today (the update then takes a full read of the table):
// a different OID (dropped and created again, F10 of the inference model), a
// column of the file changed, dropped or moved, an added column whose attnum
// does not follow the file's last one (a column dropped and added again, or
// added and dropped, since the read), a generated or identity column, a key
// column, no streamed shape inside the window that already has every added
// column (the ADD is not proven before the cut), a streamed shape inside the
// window that is neither the file's nor the file's plus the first added
// columns, a source that did not say its missing values, a copy whose footer
// records no relfilenode (taken before #3533) for a column with none, and a
// missing value longer than pgFillMaxText.

// pgAddedPlan is what planPGAddedColumns proves: the columns to fill in, the
// shape the published file records, and the key the window's changes were
// captured under.
type pgAddedPlan struct {
	fill *addedColumnsPlan
	// relation is the published file's MetaKeyPGRelation: the copy's,
	// with the added columns appended as the catalog describes them.
	relation string
	key      []string
}

// pgFillTypes are the type OIDs a missing value is filled in for: their text
// is their output function's whatever the session's settings, so the value
// read from the catalog is the text capture stores for them. bool, int2,
// int4, int8, text, numeric, bpchar, varchar, uuid.
var pgFillTypes = map[uint32]bool{16: true, 21: true, 23: true, 20: true, 25: true, 1700: true, 1042: true, 1043: true, 2950: true}

// pgFillMaxText bounds a filled-in value: a longer one could be stored out
// of line once a row is rewritten, which the stream may then not send.
const pgFillMaxText = 1024

// planPGAddedColumns says whether schema.table's copy (rel) can be brought to
// the source's columns by filling in the columns added since it was read,
// and how. why is the reason it cannot, "" with a plan.
func planPGAddedColumns(ctx context.Context, schema, table string, rel baseline.PGRelation, floor, cut uint64, shapes []metadata.PGShape) (*pgAddedPlan, string) {
	now, ok := PGSourceShapesIn(ctx)[PGTableName{schema, table}]
	if !ok {
		return nil, "the source's columns were not read"
	}
	if now.OID != rel.OID {
		return nil, "the table on the source is another one (dropped and created again)"
	}
	if len(now.Columns) <= len(rel.Columns) {
		return nil, "no column was only added"
	}
	maxOrd := 0
	for i, c := range rel.Columns {
		n := now.Columns[i]
		if c.Ordinal == 0 {
			return nil, "the copy records no column positions (taken by a version before them)"
		}
		if n.Name != c.Name || n.TypeOID != c.TypeOID || n.TypeMod != c.TypeMod || n.Ordinal != c.Ordinal {
			return nil, fmt.Sprintf("column %s of the copy is not the source's any more (changed, dropped or moved)", c.Name)
		}
		maxOrd = max(maxOrd, c.Ordinal)
	}
	for _, g := range rel.Generated {
		if g.Ordinal == 0 {
			return nil, "the copy records no column positions (taken by a version before them)"
		}
		maxOrd = max(maxOrd, g.Ordinal)
	}
	if now.Missing == nil {
		return nil, "the source did not say what rows older than the ADD hold"
	}
	added := now.Columns[len(rel.Columns):]
	plan := &addedColumnsPlan{}
	newRel := rel
	newRel.Columns = slices.Clone(rel.Columns)
	for i, c := range added {
		if c.Ordinal != maxOrd+1+i {
			return nil, fmt.Sprintf("column %s is not where an ADD after the copy's last column puts it (a column was dropped or added again since the copy was read)", c.Name)
		}
		if c.Identity != "" {
			return nil, fmt.Sprintf("column %s is an identity column", c.Name)
		}
		var fill any
		if mv, has := now.Missing[c.Name]; has {
			switch {
			case !mv.OK:
				return nil, fmt.Sprintf("the value rows older than column %s's ADD hold could not be read", c.Name)
			case !pgFillTypes[c.TypeOID]:
				return nil, fmt.Sprintf("column %s's default is of a type whose text depends on session settings", c.Name)
			case len(mv.Text) > pgFillMaxText:
				return nil, fmt.Sprintf("column %s's default is longer than %d bytes", c.Name, pgFillMaxText)
			}
			fill = mv.Text
		} else {
			switch {
			case c.NotNull:
				return nil, fmt.Sprintf("column %s is NOT NULL with no value kept for older rows", c.Name)
			case rel.RelFileNode == 0:
				return nil, fmt.Sprintf("the copy does not record the table's storage, which proves column %s left older rows NULL (taken before it was recorded; the next full read records it)", c.Name)
			case now.RelFileNode != rel.RelFileNode:
				return nil, fmt.Sprintf("the table was rewritten since the copy was read, so the rows older than column %s's ADD may hold a value", c.Name)
			}
		}
		plan.Columns = append(plan.Columns, addedColumn{Name: c.Name, Fill: fill})
		newRel.Columns = append(newRel.Columns, c)
	}
	plan.index()
	key, why := pgAddedShapesInWindow(schema, table, rel, added, floor, cut, shapes)
	if why != "" {
		return nil, why
	}
	text, err := newRel.Encode()
	if err == nil {
		_, _, err = baseline.ParsePGRelation(text)
	}
	if err != nil {
		return nil, "the new shape does not read back: " + err.Error()
	}
	return &pgAddedPlan{fill: plan, relation: text, key: key}, ""
}

// pgAddedShapesInWindow checks the shapes the stream recorded of the table
// from floor up to cut, the way checkPGShapeKey does, except that a shape may
// also be the file's plus the first k added columns. At least one must hold
// them all: what places the ADD before the cut. key is the primary key every
// shape names; an added column in it refuses.
func pgAddedShapesInWindow(schema, table string, rel baseline.PGRelation, added []baseline.PGColumn, floor, cut uint64, shapes []metadata.PGShape) (key []string, why string) {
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
		k, ok := pgShapeFilePlus(rel.Columns, added, r.Columns)
		if !ok {
			return nil, "a shape the stream recorded inside the window is neither the copy's nor the copy's with columns added"
		}
		if k == len(added) {
			full = true
		}
		pk := pgKeyOf(r.Columns)
		for _, c := range added {
			if slices.Contains(pk, c.Name) {
				return nil, fmt.Sprintf("column %s is in the primary key", c.Name)
			}
		}
		if keyed && !slices.Equal(pk, key) {
			return nil, "the primary key changed inside the window"
		}
		key, keyed = pk, true
	}
	if !full {
		return nil, "no change of the table after the ADD reached capture before the update's cut, so the ADD is not placed inside the window"
	}
	return key, ""
}

// pgShapeFilePlus reports whether seen (a streamed shape, generated columns
// left out) is file followed by the first k of added, by name, type and
// modifier, in that order.
func pgShapeFilePlus(file, added []baseline.PGColumn, seen []metadata.PGRelationColumn) (k int, ok bool) {
	var cols []metadata.PGRelationColumn
	for _, c := range seen {
		if !c.IsGenerated {
			cols = append(cols, c)
		}
	}
	if len(cols) < len(file) || len(cols) > len(file)+len(added) {
		return 0, false
	}
	want := append(slices.Clone(file), added...)
	for i, c := range cols {
		w := want[i]
		if c.Name != w.Name || c.TypeOID != w.TypeOID || c.TypeMod != w.TypeMod {
			return 0, false
		}
	}
	return len(cols) - len(file), true
}

// explainPGAddedColumns adds to the source-shape refusal why the added
// columns were not filled in. The refusal keeps its text.
func explainPGAddedColumns(err error, why string) error {
	if why == "" || !strings.Contains(err.Error(), "added") {
		return err
	}
	return fmt.Errorf("%w (the added columns are not filled in: %s)", err, why)
}

// fillPlan is the plan the merge fills rows with; nil without a plan.
func (p *pgAddedPlan) fillPlan() *addedColumnsPlan {
	if p == nil {
		return nil
	}
	return p.fill
}

// relationText is the shape the merge publishes; "" without a plan.
func (p *pgAddedPlan) relationText() string {
	if p == nil {
		return ""
	}
	return p.relation
}

// pgPublishedRelation is the shape a PostgreSQL merge publishes: the one
// with the added columns when there are some (#3533), else the source
// baseline's.
func pgPublishedRelation(in mergeInput) string {
	if in.PGRelationNow != "" {
		return in.PGRelationNow
	}
	return in.SourceBaseline.Metadata.PGRelation
}
