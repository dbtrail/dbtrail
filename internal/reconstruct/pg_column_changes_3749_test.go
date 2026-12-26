package reconstruct

import (
	"context"
	"strings"
	"testing"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/metadata"
)

// The copy of public.orders: id (key), note varchar(10), qty int, tag text.
func changedFileRel() baseline.PGRelation {
	return baseline.PGRelation{
		OID: 9000, RelFileNode: 500, PrimaryKey: []string{"id"},
		Columns: []baseline.PGColumn{
			{Name: "id", TypeOID: 23, TypeMod: -1, Type: "integer", NotNull: true, Ordinal: 1},
			{Name: "note", TypeOID: 1043, TypeMod: 14, Type: "character varying(10)", Ordinal: 2},
			{Name: "qty", TypeOID: 23, TypeMod: -1, Type: "integer", Ordinal: 3},
			{Name: "tag", TypeOID: 25, TypeMod: -1, Type: "text", Ordinal: 5},
		},
	}
}

func changedSource(oid uint32, cols ...baseline.PGColumn) context.Context {
	return WithPGSourceShapes(context.Background(), map[PGTableName]PGSourceShape{
		{"public", "orders"}: {OID: oid, Columns: cols, RelFileNode: 500},
	})
}

func changedShape(lsn uint64, cols ...baseline.PGColumn) metadata.PGShape {
	r := metadata.PGRelationSchema{OID: 9000, Schema: "public", Table: "orders", SeenLSN: lsn}
	for _, c := range cols {
		r.Columns = append(r.Columns, metadata.PGRelationColumn{Name: c.Name, Ordinal: c.Ordinal, IsPK: c.Name == "id", TypeOID: c.TypeOID, TypeMod: c.TypeMod})
	}
	return metadata.PGShape{Relation: r}
}

func TestPlanPGColumnChanges_3749(t *testing.T) {
	rel := changedFileRel()
	id, note, qty, tag := rel.Columns[0], rel.Columns[1], rel.Columns[2], rel.Columns[3]
	with := func(c baseline.PGColumn, f func(*baseline.PGColumn)) baseline.PGColumn { f(&c); return c }
	label := with(tag, func(c *baseline.PGColumn) { c.Name = "label" })
	qty8 := with(qty, func(c *baseline.PGColumn) { c.TypeOID, c.Type = 20, "bigint" })
	note40 := with(note, func(c *baseline.PGColumn) { c.TypeMod, c.Type = 44, "character varying(40)" })
	file := changedShape(90, id, note, qty, tag)
	cases := []struct {
		name     string
		now      []baseline.PGColumn
		rel      func(*baseline.PGRelation)
		oid      uint32
		shapes   []metadata.PGShape
		wantSaid string
		wantCols string
		wantWhy  string
		notMine  bool
	}{
		{name: "dropped", now: []baseline.PGColumn{id, qty, tag}, shapes: []metadata.PGShape{file, changedShape(150, id, qty, tag)},
			wantSaid: "dropped note", wantCols: "id,qty,tag"},
		{name: "renamed", now: []baseline.PGColumn{id, note, qty, label}, shapes: []metadata.PGShape{file, changedShape(150, id, note, qty, label)},
			wantSaid: "renamed tag to label", wantCols: "id,note,qty,label"},
		{name: "widened", now: []baseline.PGColumn{id, note40, qty8, tag}, shapes: []metadata.PGShape{file, changedShape(120, id, note, qty8, tag), changedShape(150, id, note40, qty8, tag)},
			wantSaid: "widened note, qty", wantCols: "id,note,qty,tag"},
		{name: "the three, one after the other", now: []baseline.PGColumn{id, qty8, label},
			shapes:   []metadata.PGShape{file, changedShape(110, id, qty, tag), changedShape(120, id, qty, label), changedShape(150, id, qty8, label)},
			wantSaid: "dropped note; renamed tag to label; widened qty", wantCols: "id,qty,label"},
		{name: "only the source's shape inside the window", now: []baseline.PGColumn{id, qty, tag}, shapes: []metadata.PGShape{changedShape(150, id, qty, tag)},
			wantSaid: "dropped note", wantCols: "id,qty,tag"},
		{name: "no shape after the ALTER", now: []baseline.PGColumn{id, qty, tag}, shapes: []metadata.PGShape{file}, wantWhy: "not placed inside the window"},
		{name: "the shape after the ALTER is past the cut", now: []baseline.PGColumn{id, qty, tag}, shapes: []metadata.PGShape{file, changedShape(250, id, qty, tag)}, wantWhy: "not placed inside the window"},
		{name: "a shape that is neither", now: []baseline.PGColumn{id, qty, tag}, shapes: []metadata.PGShape{file, changedShape(120, id, qty8, tag), changedShape(150, id, qty, tag)}, wantWhy: "neither the copy's nor the source's"},
		{name: "another table", now: []baseline.PGColumn{id, qty, tag}, oid: 9001, shapes: []metadata.PGShape{file}, wantWhy: "dropped and created again"},
		{name: "a column the copy does not have", now: []baseline.PGColumn{id, qty, tag, {Name: "new", TypeOID: 25, TypeMod: -1, Ordinal: 6}}, shapes: []metadata.PGShape{file}, notMine: true},
		{name: "dropped and added again", now: []baseline.PGColumn{id, qty, tag, with(note, func(c *baseline.PGColumn) { c.Ordinal = 6 })}, shapes: []metadata.PGShape{file}, notMine: true},
		{name: "a key column renamed", now: []baseline.PGColumn{with(id, func(c *baseline.PGColumn) { c.Name = "ident" }), note, qty, tag}, shapes: []metadata.PGShape{file}, wantWhy: "primary key"},
		{name: "a key column widened", now: []baseline.PGColumn{with(id, func(c *baseline.PGColumn) { c.TypeOID = 20 }), note, qty, tag}, shapes: []metadata.PGShape{file}, wantWhy: "primary key"},
		{name: "a key the copy does not record, dropped", now: []baseline.PGColumn{note, qty, tag}, rel: func(r *baseline.PGRelation) { r.PrimaryKey = nil },
			shapes: []metadata.PGShape{file, changedShape(150, note, qty, tag)}, wantWhy: "primary key"},
		{name: "narrowed", now: []baseline.PGColumn{id, with(note, func(c *baseline.PGColumn) { c.TypeMod = 9 }), qty, tag}, shapes: []metadata.PGShape{file}, wantWhy: "leaves every value's text"},
		{name: "int to text", now: []baseline.PGColumn{id, note, with(qty, func(c *baseline.PGColumn) { c.TypeOID = 25 }), tag}, shapes: []metadata.PGShape{file}, wantWhy: "leaves every value's text"},
		{name: "renamed to a name of the copy", now: []baseline.PGColumn{id, qty, with(tag, func(c *baseline.PGColumn) { c.Name = "note" })}, shapes: []metadata.PGShape{file}, wantWhy: "a name the copy has"},
		{name: "generated columns", now: []baseline.PGColumn{id, qty, tag}, rel: func(r *baseline.PGRelation) {
			r.Generated = []baseline.PGGeneratedColumn{{Name: "g", Type: "integer", Expr: "(qty + 1)", Ordinal: 4}}
		}, shapes: []metadata.PGShape{file}, wantWhy: "generated columns"},
		{name: "no positions in the copy", now: []baseline.PGColumn{id, qty, tag}, rel: func(r *baseline.PGRelation) { r.Columns[1].Ordinal = 0 }, shapes: []metadata.PGShape{file}, wantWhy: "no column positions"},
		{name: "names that differ by case", now: []baseline.PGColumn{id, qty, tag}, rel: func(r *baseline.PGRelation) { r.Columns[3].Name = "NOTE" }, shapes: []metadata.PGShape{file}, wantWhy: "but for the case"},
		{name: "nothing changed", now: []baseline.PGColumn{id, note, qty, tag}, shapes: []metadata.PGShape{file}, wantWhy: "no column was dropped"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := changedFileRel()
			if tc.rel != nil {
				tc.rel(&r)
			}
			oid := uint32(9000)
			if tc.oid != 0 {
				oid = tc.oid
			}
			plan, changes, why := planPGColumnChanges(changedSource(oid, tc.now...), "public", "orders", r, 100, 200, tc.shapes)
			switch {
			case tc.notMine:
				if plan != nil || why != "" {
					t.Fatalf("want neither a plan nor a reason, got plan %v, why %q", plan != nil, why)
				}
				return
			case tc.wantWhy != "":
				if plan != nil || !strings.Contains(why, tc.wantWhy) {
					t.Fatalf("want a refusal for %q, got plan %v, why %q", tc.wantWhy, plan != nil, why)
				}
				return
			case plan == nil:
				t.Fatalf("no plan: %s", why)
			}
			if got := changes.said(); got != tc.wantSaid {
				t.Errorf("the plan says %q, want %q", got, tc.wantSaid)
			}
			pub, _, err := baseline.ParsePGRelation(plan.relation)
			if err != nil {
				t.Fatal(err)
			}
			var names []string
			for i, c := range pub.Columns {
				names = append(names, c.Name)
				// What is published is the source's column: name, type and position.
				n := tc.now[i]
				if c.Name != n.Name || c.TypeOID != n.TypeOID || c.TypeMod != n.TypeMod || c.Type != n.Type || c.Ordinal != n.Ordinal {
					t.Errorf("published column %d is %+v, the source's is %+v", i, c, n)
				}
			}
			if pub.OID != r.OID || pub.RelFileNode != r.RelFileNode || strings.Join(pub.PrimaryKey, ",") != "id" {
				t.Errorf("the published shape changed more than its columns: %+v", pub)
			}
			in := mergeInput{Dropped: changes.droppedPlan(), Renamed: changes.renamedPlan()}
			if got := strings.Join(pgPublishedNames([]string{"id", "note", "qty", "tag"}, in), ","); got != tc.wantCols {
				t.Errorf("the merge writes %s, want %s", got, tc.wantCols)
			}
			if strings.Join(plan.key, ",") != "id" {
				t.Errorf("key %v", plan.key)
			}
		})
	}
}

func TestPGSameText_3749(t *testing.T) {
	col := func(oid uint32, mod int32) baseline.PGColumn { return baseline.PGColumn{TypeOID: oid, TypeMod: mod} }
	num := func(p, s int32) int32 { return (p<<16 | s) + 4 }
	for _, tc := range []struct {
		name     string
		from, to baseline.PGColumn
		want     bool
	}{
		{"smallint to int", col(21, -1), col(23, -1), true},
		{"int to bigint", col(23, -1), col(20, -1), true},
		{"smallint to bigint", col(21, -1), col(20, -1), true},
		{"bigint to int", col(20, -1), col(23, -1), false},
		{"varchar longer", col(1043, 14), col(1043, 44), true},
		{"varchar shorter", col(1043, 44), col(1043, 14), false},
		{"varchar to no limit", col(1043, 14), col(1043, -1), true},
		{"varchar no limit to a limit", col(1043, -1), col(1043, 44), false},
		{"varchar to text", col(1043, 14), col(25, -1), true},
		{"text to varchar", col(25, -1), col(1043, 44), false},
		{"numeric more digits, same scale", col(1700, num(8, 2)), col(1700, num(12, 2)), true},
		{"numeric another scale", col(1700, num(8, 2)), col(1700, num(12, 4)), false},
		{"numeric fewer digits", col(1700, num(12, 2)), col(1700, num(8, 2)), false},
		{"numeric to unbound", col(1700, num(8, 2)), col(1700, -1), false},
		{"numeric unbound to bound", col(1700, -1), col(1700, num(8, 2)), false},
		{"char(n) longer", col(1042, 14), col(1042, 44), false},
		{"int to numeric", col(23, -1), col(1700, -1), false},
		{"timestamp to timestamptz", col(1114, -1), col(1184, -1), false},
	} {
		if got := pgSameText(tc.from, tc.to); got != tc.want {
			t.Errorf("%s: %v, want %v", tc.name, got, tc.want)
		}
	}
}
